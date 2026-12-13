FROM python:3.11-slim
RUN pip install --no-cache-dir requests==2.32.3 pymongo==4.8.0
COPY loadgen.py /loadgen.py
WORKDIR /out
ENTRYPOINT ["python", "/loadgen.py"]
