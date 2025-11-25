FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py /app/app.py
COPY voters.json /app/voters.json
ENV PYTHONUNBUFFERED=1
CMD ["python","/app/app.py"]

