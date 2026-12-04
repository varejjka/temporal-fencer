FROM python:3.15-slim-trixie

WORKDIR /app
COPY src/ .
RUN pip install --no-cache-dir -r requirements.txt
USER daemon

CMD [ "python3", "./main.py" ]