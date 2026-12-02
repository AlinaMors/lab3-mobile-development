"""Run the actual experiments in an isolated, named local minikube cluster."""

import argparse
import copy
import json
import math
import platform
import secrets
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import yaml

from kube_lab.pairs import sha256_file

ROOT = Path(__file__).resolve().parents[1]
PROFILE = "skills-lab-474321"
NS = "skills-lab-474321"
QNS = "skills-quota-474321"
MIB = 1024 * 1024


def cpu_millicores(value):
    value = str(value)
    for suffix, scale in (
        ("n", Decimal("0.000001")),
        ("u", Decimal("0.001")),
        ("m", Decimal(1)),
    ):
        if value.endswith(suffix):
            return Decimal(value[:-1]) * scale
    return Decimal(value) * 1000


def pod_cpu(pod):
    spec = pod["spec"]

    def request(container):
        resources = container.get("resources", {})
        requests = resources.get("requests", {})
        return cpu_millicores(requests.get("cpu", 0))

    sidecars = Decimal(0)
    init_peak = Decimal(0)
    for container in spec.get("initContainers", []):
        if container.get("restartPolicy") == "Always":
            sidecars += request(container)
            init_peak = max(init_peak, sidecars)
        else:
            init_peak = max(init_peak, sidecars + request(container))
    regular = sum(
        (request(c) for c in spec.get("containers", [])),
        Decimal(0),
    ) + sidecars
    total = max(regular, init_peak)
    # Supported when Pod-level resources are explicitly supplied.
    if "cpu" in spec.get("resources", {}).get("requests", {}):
        total = cpu_millicores(spec["resources"]["requests"]["cpu"])
    overhead = spec.get("overhead", {})
    return total + cpu_millicores(overhead.get("cpu", 0))


def chosen_limit(peak):
    if not isinstance(peak, int) or peak <= 0:
        raise ValueError("A measured cgroup memory peak is required")
    peak_with_margin = peak * 1.25
    rounded_mib = math.ceil(peak_with_margin / (16 * MIB)) * 16
    return max(64, rounded_mib)


def oom_containers(pods):
    killed = []
    for pod in pods:
        statuses = pod.get("status", {}).get("containerStatuses", [])
        for status in statuses:
            for state in ("state", "lastState"):
                terminated = status.get(state, {}).get("terminated", {})
                if terminated.get("reason") == "OOMKilled":
                    killed.append(status)
                    break
    return killed


def parallel_overlap(pods):
    intervals = []
    for pod in pods:
        annotations = pod["metadata"].get("annotations", {})
        index = annotations.get("batch.kubernetes.io/job-completion-index")
        for status in pod.get("status", {}).get("containerStatuses", []):
            state = status.get("state", {}).get("terminated", {})
            if status["name"] == "pairs" and state.get("exitCode") == 0:
                started = datetime.fromisoformat(state["startedAt"].replace("Z", "+00:00"))
                finished = datetime.fromisoformat(state["finishedAt"].replace("Z", "+00:00"))
                intervals.append((index, started, finished))
    for a in intervals:
        for b in intervals:
            if a[0] != b[0] and a[1] < b[2] and b[1] < a[2]:
                return True
    return False


class Lab:
    def __init__(self, csv_path):
        self.csv = Path(csv_path).expanduser().resolve()
        timestamp = datetime.now(timezone.utc).strftime("%m%d-%H%M%S")
        self.token = timestamp + "-" + secrets.token_hex(2)
        self.run_id = "run-" + self.token
        self.out = ROOT / "results_k8s" / self.run_id
        self.out.mkdir(parents=True, exist_ok=True)
        (self.out / "manifests").mkdir()
        self.image = "skills-pairs:" + self.run_id
        self.transfer = "transfer-" + self.token
        self.state = {
            "run_id": self.run_id,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "host": platform.platform(),
            "python": sys.version,
            "profile": PROFILE,
            "image": self.image,
            "complete": False,
            "checks": {},
        }
        self.checkpoint()

    def checkpoint(self):
        (self.out / "evidence.json").write_text(
            json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")

    def command(self, command, *, allow_fail=False, quiet=False, stdin=None):
        printable = subprocess.list2cmdline([str(x) for x in command])
        with (self.out / "commands.log").open("a", encoding="utf-8") as log:
            log.write(f"\n$ {printable}\n")
            if not quiet:
                print("$", printable, flush=True)
            completed = subprocess.run(
                command,
                cwd=ROOT,
                stdin=stdin,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            output = completed.stdout.decode("utf-8", errors="replace")
            log.write(output + f"\nexit_code={completed.returncode}\n")
        if output and not quiet:
            print(output.rstrip(), flush=True)
        if completed.returncode and not allow_fail:
            raise RuntimeError(f"Command failed; see commands.log: {printable}\n{output[-3000:]}")
        return completed.returncode, output

    def k(self, *args, namespace=NS, **kwargs):
        command = ["minikube", "-p", PROFILE, "kubectl", "--", "--context", PROFILE]
        if namespace:
            command += ["-n", namespace]
        return self.command([*command, *map(str, args)], **kwargs)

    def get(self, kind, name=None, namespace=NS, *extra):
        args = ["get", kind]
        if name:
            args.append(name)
        args += list(extra) + ["-o", "json"]
        return json.loads(self.k(*args, namespace=namespace, quiet=True)[1])

    def save(self, name, value):
        if isinstance(value, str):
            text = value
        else:
            text = json.dumps(value, ensure_ascii=False, indent=2)
        (self.out / name).write_text(text, encoding="utf-8")

    def template(self, filename):
        path = ROOT / "k8s" / filename
        content = path.read_text(encoding="utf-8")
        objects = list(yaml.safe_load_all(content))

        def image_replacement(obj):
            if isinstance(obj, dict):
                for key, value in obj.items():
                    if key == "image" and value == "skills-pairs:lab":
                        obj[key] = self.image
                    else:
                        image_replacement(value)
            elif isinstance(obj, list):
                for value in obj:
                    image_replacement(value)
        image_replacement(objects)
        return objects

    def apply(self, name, objects, *, allow_fail=False):
        if isinstance(objects, dict):
            objects = [objects]
        path = self.out / "manifests" / name
        path.write_text(yaml.safe_dump_all(objects, sort_keys=False), encoding="utf-8")
        return self.k("apply", "-f", path, namespace=None, allow_fail=allow_fail)

    def wait(self, predicate, description, timeout=300):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            time.sleep(2)
        raise TimeoutError(description)

    def read_pvc(self, path):
        code = "import pathlib,sys; sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())"
        return self.k("exec", self.transfer, "--", "python", "-c", code, path, quiet=True)[1]

    def pvc_json(self, path):
        return json.loads(self.read_pvc(path))

    def job(self, label, mode="full", memory=512, *, indexed=False, measured=True):
        file = "50-indexed-job.yaml" if indexed else "40-job-profile.yaml"
        job = self.template(file)[0]
        name = f"pairs-{label}-{self.token}"
        job["metadata"]["name"] = name
        job["metadata"]["labels"] = {"app": "skills-pairs", "lab-run": self.run_id}
        spec = job["spec"]["template"]["spec"]
        job["spec"]["template"]["metadata"]["labels"]["lab-run"] = self.run_id
        container = spec["containers"][0]
        command = [
            "python", "-m", "kube_lab.worker", mode,
            "--run-id", self.run_id,
            "--source", "/work/input.csv",
            "--out", f"/work/{self.run_id}/{label}",
        ]
        if measured:
            command = [
                "python", "-m", "kube_lab.measure",
                "--outdir", f"/work/{self.run_id}/metrics",
                "--label", label,
                "--", *command,
            ]
        container["command"] = command
        container["resources"]["limits"]["memory"] = f"{memory}Mi"
        requested_memory = min(128, max(4, memory // 2))
        container["resources"]["requests"]["memory"] = f"{requested_memory}Mi"
        self.apply(label + ".yaml", job)
        return name

    def finish_job(self, name, label):
        def finished():
            job = self.get("job", name)
            for condition in job.get("status", {}).get("conditions", []):
                if (
                    condition.get("status") == "True"
                    and condition["type"] in {"Complete", "Failed"}
                ):
                    return job
            return None
        try:
            job = self.wait(finished, f"Job {name} did not finish", timeout=1250)
        finally:
            # Keep diagnostics even on scheduling, image, or storage failures.
            _, description = self.k("describe", "job", name, allow_fail=True, quiet=True)
            self.save(label + ".describe.txt", description)
            pods = self.get("pods", None, NS, "-l", f"job-name={name}")["items"]
            self.save(label + ".pods.json", {"items": pods})
            for pod in pods:
                _, log = self.k("logs", pod["metadata"]["name"], allow_fail=True, quiet=True)
                self.save(label + "-" + pod["metadata"]["name"] + ".log", log)
            self.save(label + ".events.json", self.get("events"))
        self.save(label + ".job.json", job)
        succeeded = any(
            c["type"] == "Complete" and c["status"] == "True"
            for c in job.get("status", {}).get("conditions", [])
        )
        return succeeded, pods

    def setup(self):
        for tool in ("docker", "minikube"):
            if not shutil.which(tool):
                raise RuntimeError(f"Install {tool}")
        if not self.csv.is_file():
            raise FileNotFoundError(f"CSV not found: {self.csv}")
        expected = json.loads((ROOT / "reference/input_object.json").read_text())
        print("Checking original CSV SHA256...", flush=True)
        digest = sha256_file(self.csv)
        if digest != expected["sha256"] or self.csv.stat().st_size != expected["bytes"]:
            raise ValueError("This is not the original CSV from homework 3: SHA256/size differs")
        self.state["source"] = {"sha256": digest, "bytes": self.csv.stat().st_size}
        self.checkpoint()
        self.save("docker-version.txt", self.command(["docker", "version"])[1])
        self.save("minikube-version.txt", self.command(["minikube", "version"])[1])
        self.command([
            "minikube", "start", "-p", PROFILE,
            "--driver=docker",
            "--cpus=2",
            "--memory=4096",
            "--nodes=1",
        ])
        self.command(["docker", "build", "-t", self.image, "."])
        self.command(["minikube", "-p", PROFILE, "image", "load", self.image])
        # A first invocation may download kubectl and print progress before JSON.
        self.k("version", namespace=None)
        self.save("kubernetes-version.json", json.loads(self.k("version", "-o", "json", namespace=None)[1]))
        nodes = self.get("nodes", namespace=None)
        if len(nodes["items"]) != 1:
            raise RuntimeError("This scenario expects one node in its dedicated minikube profile")
        self.save("nodes.json", nodes)
        self.state["node"] = nodes["items"][0]["metadata"]["name"]
        for file in ("00-namespace.yaml", "60-priorities.yaml", "70-resourcequota.yaml",
                     "10-storage.yaml", "20-rustfs.yaml"):
            self.apply(file, self.template(file))
        # A previous interrupted run can leave CPU holders or quota Pods behind.
        # Restrict cleanup to this script's labels in its dedicated cluster.
        for namespace in (NS, QNS):
            self.k("delete", "pods", "-l", "app=skills-scheduler-experiment",
                   "--ignore-not-found", "--wait=true", namespace=namespace)
        self.k("delete", "pods", "-l", "app=skills-transfer", "--ignore-not-found", "--wait=true")
        for old in self.get("jobs")["items"]:
            labels = old["metadata"].get("labels", {})
            ended = any(
                c.get("status") == "True"
                and c.get("type") in {"Complete", "Failed"}
                for c in old.get("status", {}).get("conditions", [])
            )
            if labels.get("app") == "skills-pairs" and not ended:
                self.k("delete", "job", old["metadata"]["name"], "--wait=true")
        transfer = self.template("30-transfer.yaml")[0]
        transfer["metadata"]["name"] = self.transfer
        self.apply("30-transfer.yaml", transfer)
        self.k("rollout", "status", "deployment/rustfs", "--timeout=300s")
        self.k("wait", "--for=condition=Ready", "pod/" + self.transfer, "--timeout=300s")
        code = ("import pathlib,shutil,sys; p=pathlib.Path('/work/input.csv'); "
                "p.parent.mkdir(parents=True,exist_ok=True); "
                "f=p.open('wb'); shutil.copyfileobj(sys.stdin.buffer,f,1024*1024); f.close()")
        with self.csv.open("rb") as incoming:
            self.k("exec", "-i", self.transfer, "--", "python", "-c", code, stdin=incoming)
        actual = self.k("exec", self.transfer, "--", "python", "-c",
                        "from kube_lab.pairs import sha256_file; print(sha256_file('/work/input.csv'))",
                        quiet=True)[1].strip()
        if actual != digest:
            raise ValueError("CSV copy into the volume has another SHA256")
        self.state["checks"]["cluster_and_image"] = True
        self.checkpoint()

    def memory(self):
        print("Experiment 1: actual OOMKilled, profile, and tuned memory limit", flush=True)
        for limit in (16, 8, 4):
            label = f"oom-{limit}"
            job = self.job(label, memory=limit, measured=False)
            succeeded, pods = self.finish_job(job, label)
            if oom_containers(pods):
                self.state["oom"] = {"limit_mib": limit, "pods_file": label + ".pods.json"}
                self.state["checks"]["oom_killed"] = True
                break
        else:
            raise RuntimeError("No container was actually marked OOMKilled; inspect OOM pod statuses")
        for limit in (512, 1024):
            label = f"profile-{limit}"
            job = self.job(label, memory=limit)
            succeeded, pods = self.finish_job(job, label)
            if succeeded:
                metrics = self.pvc_json(f"/work/{self.run_id}/metrics/{label}.json")
                check = self.pvc_json(f"/work/{self.run_id}/{label}/verification.json")
                if not check["all_pairs_equal"]:
                    raise ValueError("Profile result differs from homework 3")
                break
            if not oom_containers(pods):
                raise RuntimeError("Profile job failed for a reason other than OOMKilled")
        else:
            raise RuntimeError("Even a 1024Mi limit was insufficient")
        tuned = chosen_limit(metrics["cgroup_peak_bytes"])
        self.state["memory"] = {
            "profile_limit_mib": limit,
            "profile": metrics,
            "margin": 1.25,
            "rounding_mib": 16,
            "tuned_limit_mib": tuned,
        }
        self.checkpoint()
        job = self.job("tuned", memory=tuned)
        succeeded, _ = self.finish_job(job, "tuned")
        if not succeeded:
            raise RuntimeError("The tuned job failed; inspect tuned.pods.json and its logs")
        metrics = self.pvc_json(f"/work/{self.run_id}/metrics/tuned.json")
        self.save("tuned-metrics.json", metrics)
        self.state["memory"]["tuned"] = metrics
        self.state["checks"]["measured_limit_and_success"] = True
        self.checkpoint()

    def distributed(self):
        print("Experiment 2: in-cluster RustFS, four parts, two concurrent workers", flush=True)
        self.k("exec", self.transfer, "--", "python", "-m", "kube_lab.worker", "prepare",
               "--source", "/work/input.csv", "--out", f"/work/{self.run_id}/prepare",
               "--run-id", self.run_id, "--parts", "4")
        manifest = self.pvc_json(f"/work/{self.run_id}/prepare/manifest.json")
        self.save("s3-manifest.json", manifest)
        limit = self.state["memory"]["tuned_limit_mib"]
        job = self.job("parallel", mode="part", memory=limit, indexed=True)
        succeeded, pods = self.finish_job(job, "parallel")
        if not succeeded:
            raise RuntimeError("Indexed job failed")
        overlap = parallel_overlap(pods)
        if not overlap:
            raise RuntimeError("No overlap of different successful indexes was observed")
        for index in range(4):
            metrics = self.pvc_json(f"/work/{self.run_id}/metrics/parallel-{index}.json")
            self.save(f"parallel-{index}-metrics.json", metrics)
        job = self.job("final", mode="reduce", memory=limit)
        succeeded, _ = self.finish_job(job, "final")
        if not succeeded:
            raise RuntimeError("Reducer failed")
        for name in ("verification.json", "top10.csv", "counts_2.csv"):
            self.save(name, self.read_pvc(f"/work/{self.run_id}/final/{name}"))
        check = json.loads((self.out / "verification.json").read_text(encoding="utf-8"))
        self.state["calculation"] = check
        self.state["checks"]["s3_in_cluster"] = manifest["download_verified"]
        self.state["checks"]["parallel_execution"] = overlap
        self.state["checks"]["all_pairs_match_hw3"] = check["all_pairs_equal"] and check["top10_equal"]
        self.save("s3-deployment.json", self.get("deployment", "rustfs"))
        self.save("s3-service.json", self.get("service", "rustfs"))
        self.save("storage.json", self.get("pvc"))
        self.checkpoint()

    def holding_pod(self, name, cpu, priority=None):
        pod = self.template("80-quota-pod.yaml")[0]
        pod["metadata"] = {
            "name": name,
            "namespace": NS,
            "labels": {
                "lab-run": self.run_id,
                "app": "skills-scheduler-experiment",
            },
        }
        spec = pod["spec"]
        spec["terminationGracePeriodSeconds"] = 0
        spec["nodeSelector"] = {"kubernetes.io/hostname": self.state["node"]}
        if priority:
            spec["priorityClassName"] = priority
        container = spec["containers"][0]
        container["command"][-1] = "import time; time.sleep(3600)"
        container["resources"]["requests"]["cpu"] = f"{cpu}m"
        container["resources"]["limits"]["cpu"] = f"{cpu}m"
        return pod

    def running(self, name, namespace=NS):
        def is_running():
            pod = self.get("pod", name, namespace)
            return pod.get("status", {}).get("phase") == "Running"

        return self.wait(is_running, f"Pod {name} never became Running")

    def delete_pod(self, name, namespace=NS):
        self.k("delete", "pod", name, "--wait=true", "--ignore-not-found", namespace=namespace)

    def scheduling(self):
        print("Experiment 3: waiting for CPU, then priority preemption", flush=True)
        node = self.get("node", self.state["node"], namespace=None)
        pods = self.get("pods", None, None, "-A")["items"]
        used = Decimal(0)
        for pod in pods:
            if pod["spec"].get("nodeName") != self.state["node"]:
                continue
            phase = pod.get("status", {}).get("phase")
            if phase in {"Succeeded", "Failed"}:
                continue
            used += pod_cpu(pod)
        capacity = cpu_millicores(node["status"]["allocatable"]["cpu"])
        free = int(capacity - used)
        if free < 500:
            raise RuntimeError("Less than 500m CPU is free in the dedicated training cluster")
        amount = math.ceil(free * 0.7)
        self.state["scheduling"] = {
            "allocatable_cpu_m": str(capacity),
            "already_requested_cpu_m": str(used),
            "free_cpu_m": free,
            "each_test_pod_cpu_m": amount,
        }
        self.save("scheduling-before-pods.json", {"items": pods})
        low = "cpu-holder-" + self.token
        waiting = "cpu-waiting-" + self.token
        self.apply("cpu-holder.yaml", self.holding_pod(low, amount))
        self.running(low)
        self.apply("cpu-waiting.yaml", self.holding_pod(waiting, amount))
        def insufficient():
            pod = self.get("pod", waiting)
            for c in pod.get("status", {}).get("conditions", []):
                if (
                    c["type"] == "PodScheduled"
                    and c["status"] == "False"
                    and "insufficient cpu" in c.get("message", "").lower()
                ):
                    return pod
            return None
        pod = self.wait(insufficient, "No Insufficient cpu condition was observed")
        self.save("cpu-pending.json", pod)
        self.save("cpu-pending.describe.txt", self.k("describe", "pod", waiting, quiet=True)[1])
        self.save("cpu-pending.events.json", self.get("events"))
        self.state["checks"]["insufficient_cpu"] = True
        self.delete_pod(waiting)
        self.delete_pod(low)

        low = "priority-low-" + self.token
        high = "priority-high-" + self.token
        self.apply("priority-low.yaml", self.holding_pod(low, amount, "skills-low-474321"))
        self.running(low)
        before = self.get("pod", low)
        uid = before["metadata"]["uid"]
        self.save("preemption-low-before.json", before)
        self.apply("priority-high.yaml", self.holding_pod(high, amount, "skills-high-474321"))
        self.running(high)
        def preempted_event():
            events = self.get("events")
            matches = [
                e for e in events["items"]
                if e.get("involvedObject", {}).get("uid") == uid
                and e.get("reason") == "Preempted"
            ]
            if matches:
                return events
            return None
        events = self.wait(preempted_event, "A Preempted event for the low-priority Pod was not found", timeout=120)
        self.save("preemption.events.json", events)
        self.save("preemption-high-after.json", self.get("pod", high))
        self.state["preemption"] = {
            "victim_uid": uid,
            "high_pod": high,
            "event_reason": "Preempted",
        }
        self.state["checks"]["priority_preemption"] = True
        self.delete_pod(high)
        self.delete_pod(low)
        self.checkpoint()

    def quota(self):
        print("Experiment 4: namespace ResourceQuota admission rejection", flush=True)
        self.apply("70-resourcequota.yaml", self.template("70-resourcequota.yaml"))
        first = self.template("80-quota-pod.yaml")[0]
        first["metadata"]["name"] = "quota-first-" + self.token
        first["metadata"]["labels"] = {"app": "skills-scheduler-experiment", "lab-run": self.run_id}
        second = copy.deepcopy(first)
        second["metadata"]["name"] = "quota-second-" + self.token
        def quota_initialized():
            quota = self.get("resourcequota", "training-quota", QNS)
            return quota.get("status", {}).get("hard")

        self.wait(quota_initialized, "Quota was not initialized")
        self.apply("quota-first.yaml", first)
        self.running(first["metadata"]["name"], QNS)
        def quota_cpu_used():
            quota = self.get("resourcequota", "training-quota", QNS)
            status = quota.get("status", {})
            used = status.get("used", {})
            return cpu_millicores(used.get("requests.cpu", 0))

        self.wait(
            lambda: quota_cpu_used() == 400,
            "Quota usage did not reach 400m",
        )
        self.save("quota-before.json", self.get("resourcequota", "training-quota", QNS))
        code, message = self.apply("quota-second.yaml", second, allow_fail=True)
        self.save("quota-rejection.txt", message)
        if (
            code == 0
            or "exceeded quota" not in message.lower()
            or "forbidden" not in message.lower()
        ):
            raise RuntimeError("The second Pod was not rejected by ResourceQuota")
        absent_code, absent = self.k("get", "pod", second["metadata"]["name"],
                                     namespace=QNS, allow_fail=True, quiet=True)
        if absent_code == 0 or "notfound" not in absent.lower().replace(" ", ""):
            raise RuntimeError("Quota-rejected Pod unexpectedly exists")
        self.delete_pod(first["metadata"]["name"], QNS)
        self.wait(
            lambda: quota_cpu_used() == 0,
            "Quota usage was not released",
        )
        self.apply("quota-second-retry.yaml", second)
        self.running(second["metadata"]["name"], QNS)
        self.save("quota-accepted-after-release.json", self.get("pod", second["metadata"]["name"], QNS))
        self.state["quota"] = {
            "hard_cpu_m": 700,
            "each_request_cpu_m": 400,
            "second_rejected": True,
            "accepted_after_release": True,
        }
        self.state["checks"]["namespace_quota"] = True
        self.delete_pod(second["metadata"]["name"], QNS)
        self.checkpoint()

    def execute(self):
        try:
            self.setup()
            self.memory()
            self.distributed()
            self.scheduling()
            self.quota()
            required = {
                "cluster_and_image",
                "oom_killed",
                "measured_limit_and_success",
                "s3_in_cluster",
                "parallel_execution",
                "all_pairs_match_hw3",
                "insufficient_cpu",
                "priority_preemption",
                "namespace_quota",
            }
            if not all(self.state["checks"].get(k) is True for k in required):
                raise RuntimeError("A required experiment has no evidence")
            self.state["complete"] = True
            self.state["finished_at"] = datetime.now(timezone.utc).isoformat()
            self.save("final-pods.json", self.get("pods"))
            self.save("final-events.json", self.get("events"))
        except Exception as exc:
            self.state["error"] = str(exc)
            self.checkpoint()
            print("Run incomplete:", exc, flush=True)
            return 1
        finally:
            self.checkpoint()
        print("Complete. Results:", self.out, flush=True)
        return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", required=True, help="Original it_vacancies_2024.csv")
    args = parser.parse_args()
    sys.exit(Lab(args.csv).execute())


if __name__ == "__main__":
    main()
