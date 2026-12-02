FROM python:3.13-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements_kubernetes.txt ./
RUN pip install --no-cache-dir -r requirements_kubernetes.txt
COPY common.py ./
COPY kube_lab ./kube_lab
COPY reference ./reference
RUN groupadd -g 10001 student && useradd -u 10001 -g student -m student
USER 10001:10001
CMD ["python", "-m", "kube_lab.worker", "--help"]
