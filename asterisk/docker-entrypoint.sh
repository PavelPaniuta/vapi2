#!/bin/sh
set -e

export ARI_PASSWORD="${ARI_PASSWORD:-change-this-ari-secret}"

mkdir -p /var/log/asterisk/cdr-csv

python3 /usr/local/bin/render_templates.py

# Фоном ждём загрузку модуля res_pjsip и включаем PJSIP-логгер,
# чтобы в docker logs vapi2-asterisk были видны точные SIP-ответы провайдера.
if [ "${PJSIP_LOGGER:-1}" = "1" ]; then
  (
    for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
      sleep 2
      if /usr/sbin/asterisk -rx "module show like res_pjsip.so" 2>/dev/null | grep -q "Running"; then
        /usr/sbin/asterisk -rx "pjsip set logger on" >/dev/null 2>&1 || true
        /usr/sbin/asterisk -rx "core set verbose 5"  >/dev/null 2>&1 || true
        echo "docker-entrypoint.sh: PJSIP logger enabled (verbose=5)" >&2
        break
      fi
    done
  ) &
fi

# ASTERISK_RTP_DEBUG=1 — в docker logs строки «Sent RTP packet to <ip>:<port>» (chan_rtp; шумно на проде).
if [ "${ASTERISK_RTP_DEBUG:-0}" = "1" ]; then
  (
    for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
      sleep 2
      if /usr/sbin/asterisk -rx "module show like res_rtp" 2>/dev/null | grep -q "Running"; then
        /usr/sbin/asterisk -rx "rtp set debug on" >/dev/null 2>&1 || true
        echo "docker-entrypoint.sh: rtp set debug on (ASTERISK_RTP_DEBUG=1)" >&2
        break
      fi
    done
  ) &
fi

echo "Asterisk starting with ARI on 8088 (SIP: ${SIP_LOGIN:-from sip-test page})..."
exec /usr/sbin/asterisk -f -vvv
