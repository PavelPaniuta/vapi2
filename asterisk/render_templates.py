#!/usr/bin/env python3
"""Генерация /etc/asterisk/pjsip.conf (base + include) и frag.conf с учётными данными Zadarma."""
import os
import pathlib
import re
import sys


def norm(name: str, default: str = "") -> str:
    v = os.environ.get(name, default) or default
    v = v.replace("\r", "").replace("\ufeff", "").strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in ('"', "'"):
        v = v[1:-1].strip()
    return v


# Хосты из официальной документации Zadarma (в т.ч. региональные POP для identify).
ALLOWED_ZADARMA_HOSTS = (
    "sip.zadarma.com",
    "pbx.zadarma.com",
    "sipurifr.zadarma.com",
    "sipde.zadarma.com",
    "sipfr2.zadarma.com",
    "sipuriny.zadarma.com",
)


def digits_only(s: str) -> str:
    return "".join(c for c in s if c.isdigit())


def caller_id_pjsip_line() -> str:
    d = digits_only(norm("OUTBOUND_CALLER_ID"))
    if 10 <= len(d) <= 15:
        return f"callerid= <{d}>\n"
    return ""


def resolve_external_ipv4() -> str:
    """Docker: external_media_address=auto часто даёт SDP c=IN IP4 (null) — без дозвона."""
    v = norm("ASTERISK_EXTERNAL_IPV4")
    if v:
        return v
    try:
        import urllib.request

        # В slim-образах HTTPS часто без ca-certificates; HTTP ipify достаточен для чтения WAN IP.
        req = urllib.request.Request(
            "http://api.ipify.org",
            headers={"User-Agent": "Vapi2-Asterisk-render/1"},
        )
        with urllib.request.urlopen(req, timeout=5) as r:
            ip = r.read().decode().strip()
        parts = ip.split(".")
        if (
            len(parts) == 4
            and all(p.isdigit() and 0 <= int(p) <= 255 for p in parts)
            and not ip.startswith("127.")
        ):
            print(f"render_templates.py: внешний IPv4 (ipify): {ip}", file=sys.stderr)
            return ip
    except Exception as e:
        print(f"render_templates.py: ipify не удалось: {e}", file=sys.stderr)
    print(
        "render_templates.py: ERROR — задайте ASTERISK_EXTERNAL_IPV4 в .env (публичный WAN IP). "
        "Иначе в SDP будет (null) и Zadarma не дозвонится.",
        file=sys.stderr,
    )
    return "127.0.0.1"


def _looks_like_sip_host(h: str) -> bool:
    if not h or len(h) > 253 or ".." in h:
        return False
    parts = h.split(".")
    if len(parts) == 4 and all(p.isdigit() for p in parts):
        try:
            return all(0 <= int(p) <= 255 for p in parts)
        except ValueError:
            return False
    return bool(re.match(r"^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$", h, re.I))


def zadarma_sip_host() -> str:
    h = norm("ZADARMA_SIP_HOST", "sip.zadarma.com")
    if h in ALLOWED_ZADARMA_HOSTS or _looks_like_sip_host(h):
        return h.lower()
    print(
        f"render_templates.py: ZADARMA_SIP_HOST={h!r} не похож на FQDN/IP, использую sip.zadarma.com",
        file=sys.stderr,
    )
    return "sip.zadarma.com"


def write_frag(login: str, password: str, host: str) -> None:
    frag_src = pathlib.Path("/templates/zadarma.fragment.template")
    if not frag_src.is_file():
        print(f"render_templates.py: нет {frag_src}", file=sys.stderr)
        raise SystemExit(1)
    frag_dir = pathlib.Path("/etc/asterisk/pjsip-user")
    frag_dir.mkdir(parents=True, exist_ok=True)
    text = frag_src.read_text(encoding="utf-8")
    text = text.replace("__SIP_LOGIN__", login)
    text = text.replace("__SIP_PASSWORD__", password)
    text = text.replace("__ZADARMA_SIP_HOST__", host)
    text = text.replace("__CALLER_ID_LINE__", caller_id_pjsip_line())
    (frag_dir / "frag.conf").write_text(text, encoding="utf-8")


def main() -> int:
    host = zadarma_sip_host()
    login = norm("SIP_LOGIN")
    password = norm("SIP_PASSWORD")
    if not login or not password:
        login = login or "replace-me"
        password = password or "replace-me"
        print(
            "render_templates.py: WARNING — SIP_LOGIN/SIP_PASSWORD пусты в .env; подставлены заглушки. "
            "Откройте http://localhost:8765/sip-test.html и сохраните учётные данные.",
            file=sys.stderr,
        )

    base_src = pathlib.Path("/templates/pjsip-base.conf")
    if not base_src.is_file():
        print(f"render_templates.py: нет {base_src}", file=sys.stderr)
        return 1
    base_text = base_src.read_text(encoding="utf-8")
    ext_ip = resolve_external_ipv4()
    base_text = base_text.replace("__ASTERISK_EXTERNAL_IP__", ext_ip)
    pathlib.Path("/etc/asterisk/pjsip.conf").write_text(base_text, encoding="utf-8")

    write_frag(login, password, host)

    ari_pw = norm("ARI_PASSWORD") or "change-this-ari-secret"
    ari_src = pathlib.Path("/templates/ari.conf.template")
    ari_dst = pathlib.Path("/etc/asterisk/ari.conf")
    if not ari_src.is_file():
        print(f"render_templates.py: нет {ari_src}", file=sys.stderr)
        return 1
    text = ari_src.read_text(encoding="utf-8")
    text = text.replace("__ARI_PASSWORD__", ari_pw)
    ari_dst.write_text(text, encoding="utf-8")

    print(
        f"render_templates.py: pjsip + frag + ari записаны, SIP_LOGIN={login!r}, ZADARMA_SIP_HOST={host!r}, "
        f"external_ip={ext_ip!r} (длина пароля {len(password)} симв.)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
