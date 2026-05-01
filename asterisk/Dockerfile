# Тот же Asterisk 20 + python3 для безопасной подстановки пароля в шаблоны
FROM andrius/asterisk:20

USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends python3 ca-certificates \
  && rm -rf /var/lib/apt/lists/*

COPY render_templates.py /usr/local/bin/render_templates.py
RUN chmod +x /usr/local/bin/render_templates.py

# Остаёмся root: entrypoint пишет /etc/asterisk/*.conf; Asterisk в docker-entrypoint запускается как раньше.
