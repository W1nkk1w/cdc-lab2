FROM python:3.12-slim
WORKDIR /app
COPY node.py .
USER 10001
EXPOSE 8000
CMD ["python", "-Bu", "node.py"]
