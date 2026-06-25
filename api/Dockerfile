FROM python:3.11-slim

WORKDIR /app
COPY . .

RUN pip install --no-cache-dir \
    fastapi==0.111.0 \
    uvicorn[standard]==0.30.1 \
    python-jose[cryptography]==3.3.0 \
    passlib[bcrypt]==1.7.4 \
    httpx==0.27.0 \
    pydantic==2.7.4 \
    prometheus-fastapi-instrumentator==7.0.0 \
    deltalake==0.18.0 \
    pandas==2.2.2 \
    pyarrow==16.1.0 \
    boto3==1.34.0

EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
