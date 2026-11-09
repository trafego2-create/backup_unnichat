"""
Webhook de backup de conversas da Unnichat.

Chamado pelo fluxo de automação de cada conexão (INSS/TJ/BB) quando um
contato recebe a tag backup_supabase_{course}. Busca as mensagens do
contato e arquiva tudo: texto direto na tabela, mídia (áudio/vídeo/
imagem/documento) no Supabase Storage com o caminho salvo na tabela.

Rota: POST /webhook/{course}   (course = inss | tj | bb)
Header obrigatório: X-Webhook-Secret
Body: o objeto que a própria Unnichat manda (contém "contact.id" ou "id").
"""

import html
import io
import mimetypes
import os
import secrets
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import requests
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from starlette.concurrency import run_in_threadpool
from supabase import create_client

PAGE_SIZE = 50
WORKER_BATCH_SIZE = 3
WORKER_POLL_IDLE_SECONDS = 5
MAX_RETRIES = 3

UNNICHAT_API_BASE = "https://unnichat.com.br/api"
SUPABASE_BUCKET = "unnichat-audios"

UNNICHAT_TOKENS = {
    "inss": os.environ["UNNICHAT_TOKEN_INSS"],
    "tj": os.environ["UNNICHAT_TOKEN_TJ"],
    "bb": os.environ["UNNICHAT_TOKEN_BB"],
    # .get() aqui (não []) pra não derrubar o serviço inteiro se essa var
    # ainda não tiver sido criada no EasyPanel — os outros cursos continuam
    # funcionando normalmente enquanto isso.
    "perpetuo": os.environ.get("UNNICHAT_TOKEN_PERPETUO"),
}
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
DASHBOARD_PASSWORD = os.environ["DASHBOARD_PASSWORD"]
# Opcional: URL de webhook Discord/Slack. Se não configurar, o serviço
# funciona normalmente, só que sem alerta (fica só visível no /dashboard).
ERROR_WEBHOOK_URL = os.environ.get("ERROR_WEBHOOK_URL")

# Cliente do Supabase por thread — evita erros de conexão (ConnectionTerminated,
# "dictionary changed size during iteration") que aconteciam ao compartilhar
# um único client entre o worker pool (3 threads) e o request handler.
_thread_local = threading.local()


def supabase():
    if not hasattr(_thread_local, "client"):
        _thread_local.client = create_client(
            os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_ROLE_KEY"]
        )
    return _thread_local.client


def with_retry(fn, *, retries: int = 3, base_delay: float = 0.5):
    """Roda fn() com retry (backoff simples) — o cliente Supabase, sob carga
    concorrente, ocasionalmente derruba a conexão HTTP/2 no meio do caminho
    (ConnectionTerminated / connection reset), e uma nova tentativa quase
    sempre resolve."""
    last_exc = None
    for attempt in range(retries):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if attempt < retries - 1:
                time.sleep(base_delay * (attempt + 1))
                # descarta o client dessa thread — pode estar com a conexão
                # quebrada, força recriar do zero na próxima tentativa
                if hasattr(_thread_local, "client"):
                    del _thread_local.client
    raise last_exc


def notify_error(course: str, contact_id: str, error_message: str) -> None:
    """Dispara um alerta (Discord/Slack) quando um item esgota as tentativas
    e vira erro definitivo. Sem ERROR_WEBHOOK_URL configurado, não faz nada —
    o erro continua visível só no /dashboard."""
    if not ERROR_WEBHOOK_URL:
        return
    try:
        requests.post(
            ERROR_WEBHOOK_URL,
            json={"content": f"⚠️ Backup Unnichat: falha definitiva em `{course}/{contact_id}` — {error_message[:300]}"},
            timeout=10,
        )
    except Exception as exc:
        print(f"notify_error: falha ao enviar alerta — {exc}")


app = FastAPI()
basic_auth = HTTPBasic()

# Pool de tamanho fixo (3 threads) pra processar a fila — diferente de criar
# uma thread nova por item (o que já causou explosão de threads e derrubou
# o serviço uma vez), o executor enfileira o excedente sem gastar recurso.
WORKER_POOL = ThreadPoolExecutor(max_workers=3)


def require_dashboard_auth(credentials: HTTPBasicCredentials = Depends(basic_auth)) -> None:
    if not secrets.compare_digest(credentials.password, DASHBOARD_PASSWORD):
        raise HTTPException(status_code=401, detail="unauthorized", headers={"WWW-Authenticate": "Basic"})


def log_rejected_webhook(course: str, body, reason: str) -> None:
    """Registra uma rejeição de webhook (payload invalido, course errado,
    contactId ausente, etc) como erro definitivo na fila — antes disso essas
    falhas só apareciam nos logs crus do EasyPanel, invisíveis no dashboard."""
    try:
        contact_id = "unknown"
        if isinstance(body, dict):
            contact_obj = body.get("contact") or body.get("data") or body
            if isinstance(contact_obj, dict):
                contact_id = contact_obj.get("id") or body.get("contactId") or "unknown"
        with_retry(
            lambda: supabase()
            .table("unnichat_backup_queue")
            .insert(
                {
                    "course": course,
                    "contact_id": contact_id,
                    "status": "error",
                    "error_message": f"rejeitado no webhook: {reason}"[:500],
                    "retry_count": MAX_RETRIES,
                }
            )
            .execute()
        )
    except Exception as exc:
        print(f"log_rejected_webhook: falha ao registrar rejeição — {exc}")


@app.post("/webhook/{course}")
async def webhook(course: str, request: Request, x_webhook_secret: str = Header(None)):
    if x_webhook_secret != WEBHOOK_SECRET:
        raise HTTPException(status_code=401, detail="unauthorized")

    try:
        body = await request.json()
    except Exception as exc:
        await run_in_threadpool(log_rejected_webhook, course, None, f"payload não é JSON válido: {exc}")
        raise HTTPException(status_code=400, detail="payload inválido")

    if course not in UNNICHAT_TOKENS:
        await run_in_threadpool(log_rejected_webhook, course, body, "course inválido")
        raise HTTPException(status_code=400, detail="course inválido")
    if not UNNICHAT_TOKENS[course]:
        await run_in_threadpool(log_rejected_webhook, course, body, f"token não configurado pra course={course}")
        raise HTTPException(status_code=500, detail=f"token não configurado pra course={course}")

    # A Unnichat manda o contato solto no corpo, ou aninhado em "contact"/"data"
    # dependendo do gatilho da automação.
    contact_obj = body.get("contact") or body.get("data") or body
    contact_id = contact_obj.get("id") or body.get("contactId")
    if not contact_id:
        await run_in_threadpool(log_rejected_webhook, course, body, "contactId ausente no body")
        raise HTTPException(status_code=400, detail="contactId ausente no body")
    phone_number = contact_obj.get("phoneNumber")
    contact_name = contact_obj.get("name")

    # Grava na fila (tabela) ANTES de responder — diferente de background
    # tasks em memória, isso sobrevive a um crash/restart do container.
    # Um worker separado (thread em loop, iniciado no startup) consome essa
    # fila aos poucos.
    #
    # run_in_threadpool: a chamada ao Supabase é síncrona (bloqueante). Sem
    # isso, ela trava o event loop inteiro enquanto espera resposta —
    # significa que o servidor só consegue atender UMA requisição por vez
    # nesse trecho. Num pico de milhares em poucos minutos (como aconteceu
    # com o TJ), isso enche a fila de conexão e a Unnichat toma timeout
    # antes da gente sequer conseguir gravar.
    await run_in_threadpool(
        with_retry,
        lambda: supabase()
        .table("unnichat_backup_queue")
        .insert(
            {
                "course": course,
                "contact_id": contact_id,
                "phone_number": phone_number,
                "contact_name": contact_name,
                "status": "pending",
            }
        )
        .execute(),
    )

    return {"success": True, "queued": True, "contactId": contact_id, "course": course}


# 30min: num pico grande (milhares de itens, só 3 workers), um item pode
# legitimamente ficar esperando na fila interna do executor por bastante
# tempo sem estar travado de verdade — esse limiar precisa ser folgado
# o suficiente pra não reenfileirar (e processar 2x) algo que só está
# devagar, só pegar o que realmente ficou órfão (worker morreu no meio).
STALE_PROCESSING_MINUTES = 30
STALE_CHECK_INTERVAL_SECONDS = 60


def requeue_stale_processing() -> None:
    """Itens presos em "processing" há muito tempo (o worker provavelmente
    morreu no meio — restart do container, deploy, etc) voltam sozinhos pra
    "pending". Sem isso, um crash no meio do processamento perde o item pra
    sempre (nada mais pega de volta um "processing" travado)."""
    cutoff = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - STALE_PROCESSING_MINUTES * 60))
    result = with_retry(
        lambda: supabase()
        .table("unnichat_backup_queue")
        .update({"status": "pending"})
        .eq("status", "processing")
        .lt("created_at", cutoff)
        .execute()
    )
    if result.data:
        print(f"worker: recuperou {len(result.data)} item(ns) presos em 'processing'")


_worker_last_heartbeat = time.monotonic()


def worker_loop() -> None:
    global _worker_last_heartbeat
    print("worker: iniciado")
    last_stale_check = 0.0
    while True:
        _worker_last_heartbeat = time.monotonic()
        try:
            if time.monotonic() - last_stale_check > STALE_CHECK_INTERVAL_SECONDS:
                requeue_stale_processing()
                last_stale_check = time.monotonic()

            result = with_retry(
                lambda: supabase()
                .table("unnichat_backup_queue")
                .select("*")
                .eq("status", "pending")
                .order("created_at")
                .limit(WORKER_BATCH_SIZE)
                .execute()
            )
            rows = result.data
            if not rows:
                time.sleep(WORKER_POLL_IDLE_SECONDS)
                continue

            for row in rows:
                # marca como "processing" na hora pra não pegar de novo no
                # proximo poll enquanto ainda esta rodando
                with_retry(
                    lambda row=row: supabase()
                    .table("unnichat_backup_queue")
                    .update({"status": "processing"})
                    .eq("id", row["id"])
                    .execute()
                )
                WORKER_POOL.submit(process_queue_item, row)

            # sempre pausa um pouco entre lotes, mesmo com fila cheia — evita
            # bater no Supabase sem parar só pra marcar "processing"
            time.sleep(1)
        except Exception as exc:
            print(f"worker: erro no loop — {exc}")
            time.sleep(WORKER_POLL_IDLE_SECONDS)


def process_queue_item(row: dict) -> None:
    # a concorrência já é limitada pelo tamanho fixo do WORKER_POOL (3
    # threads), então essa função roda no máximo 3 vezes ao mesmo tempo.
    course = row["course"]
    contact_id = row["contact_id"]
    try:
        token = UNNICHAT_TOKENS[course]
        headers = {"Authorization": f"Bearer {token}"}

        # O payload da automação não traz "createdAt" (só vem no GET
        # /contact/{id} completo), então buscamos separado.
        contact_resp = requests.get(f"{UNNICHAT_API_BASE}/contact/{contact_id}", headers=headers, timeout=30)
        contact_created_at = contact_resp.json().get("data", {}).get("createdAt") if contact_resp.ok else None

        resp = requests.get(
            f"{UNNICHAT_API_BASE}/contact/{contact_id}/messages",
            headers=headers,
            timeout=30,
        )
        resp.raise_for_status()
        messages = resp.json()["data"]

        # Cada mensagem é isolada — uma falhar não pode impedir as outras de
        # serem tentadas (senão o loop para na primeira e as mensagens
        # seguintes desse contato nunca chegam a ser processadas).
        failed = []
        for msg in messages:
            try:
                backup_message(
                    course, contact_id, row.get("phone_number"), row.get("contact_name"), contact_created_at, msg
                )
            except Exception as msg_exc:
                failed.append((msg.get("id"), str(msg_exc)))

        if failed:
            raise Exception(
                f"{len(failed)}/{len(messages)} mensagens falharam — ex: {failed[0][0]}: {failed[0][1][:200]}"
            )

        with_retry(
            lambda: supabase()
            .table("unnichat_backup_queue")
            .update({"status": "done"})
            .eq("id", row["id"])
            .execute()
        )
        print(f"[{course}] {contact_id}: {len(messages)} mensagens processadas")
    except Exception as exc:
        error_message = str(exc)[:500]
        retry_count = row.get("retry_count", 0) + 1
        # tenta mais algumas vezes antes de desistir de vez — cobre erro
        # transitório (rede, API fora do ar por um instante). Erro
        # permanente (ex: "contact not found in this connection") também
        # vai tentar de novo, mas falha do mesmo jeito nas 3x e para aí.
        next_status = "pending" if retry_count < MAX_RETRIES else "error"
        with_retry(
            lambda: supabase()
            .table("unnichat_backup_queue")
            .update({"status": next_status, "error_message": error_message, "retry_count": retry_count})
            .eq("id", row["id"])
            .execute()
        )
        if next_status == "error":
            print(f"[{course}] {contact_id}: ERRO definitivo após {retry_count} tentativas — {exc}")
            notify_error(course, contact_id, error_message)
        else:
            print(f"[{course}] {contact_id}: falhou (tentativa {retry_count}/{MAX_RETRIES}), voltando pra fila — {exc}")


# Se o worker ficar sem dar sinal de vida por mais que isso, o watchdog
# assume que ele morreu/travou (pode acontecer sem gerar nenhum erro — ele
# simplesmente para de rodar, de um jeito que já vimos acontecer em
# produção) e religa sozinho, avisando via ERROR_WEBHOOK_URL se configurado.
WATCHDOG_CHECK_INTERVAL_SECONDS = 60
WATCHDOG_STALE_THRESHOLD_SECONDS = 180


def watchdog_loop() -> None:
    while True:
        time.sleep(WATCHDOG_CHECK_INTERVAL_SECONDS)
        idle_for = time.monotonic() - _worker_last_heartbeat
        if idle_for > WATCHDOG_STALE_THRESHOLD_SECONDS:
            msg = f"worker sem sinal de vida há {idle_for:.0f}s — reiniciado automaticamente pelo watchdog"
            print(f"watchdog: {msg}")
            notify_error("sistema", "worker", msg)
            threading.Thread(target=worker_loop, daemon=True).start()


@app.on_event("startup")
def start_worker() -> None:
    threading.Thread(target=worker_loop, daemon=True).start()
    threading.Thread(target=watchdog_loop, daemon=True).start()


def backup_message(
    course: str,
    contact_id: str,
    phone_number: str,
    contact_name: str,
    contact_created_at: str,
    msg: dict,
) -> dict:
    message_id = msg["id"]

    existing = with_retry(
        lambda: supabase()
        .table("unnichat_message_backups")
        .select("message_id")
        .eq("message_id", message_id)
        .execute()
    )
    if existing.data:
        return {"messageId": message_id, "status": "already_backed_up"}

    row = {
        "message_id": message_id,
        "contact_id": contact_id,
        "phone_number": phone_number,
        "contact_name": contact_name,
        "contact_created_at": contact_created_at,
        "course": course,
        "message_type": msg.get("type", "unknown"),
        "sender_by": msg.get("senderBy"),
        "message_date": msg["date"],
        "text_content": msg.get("message"),
        "storage_path": None,
        "original_url": None,
    }

    if msg.get("url"):
        media_resp = requests.get(msg["url"], timeout=60)
        media_resp.raise_for_status()

        ext = msg["url"].split("?")[0].rsplit(".", 1)[-1]
        content_type = mimetypes.guess_type(f"file.{ext}")[0] or "application/octet-stream"
        storage_path = f"{course}/{contact_id}/{message_id}.{ext}"

        # upsert=true: numa tentativa anterior (que falhou depois do upload,
        # antes do insert na tabela) o arquivo já pode existir no Storage —
        # sem upsert, a 2a tentativa falharia com "já existe" pra sempre,
        # travando essa mensagem em erro permanente mesmo sendo recuperável.
        with_retry(
            lambda: supabase()
            .storage.from_(SUPABASE_BUCKET)
            .upload(storage_path, media_resp.content, {"content-type": content_type, "upsert": "true"})
        )

        row["storage_path"] = storage_path
        row["original_url"] = msg["url"]

    with_retry(lambda: supabase().table("unnichat_message_backups").insert(row).execute())

    return {"messageId": message_id, "status": "backed_up"}


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/")
async def root():
    # Abrir o domínio na raiz leva direto ao painel, em vez de devolver 404.
    return RedirectResponse(url="/dashboard")


COURSE_LABELS = {"inss": "INSS", "tj": "TJ", "bb": "BB", "perpetuo": "Perpétuo"}
COURSE_PILL_CLASS = {"inss": "info", "tj": "warning", "bb": "danger", "perpetuo": "neutral"}


def queue_count(statuses: list[str]) -> int:
    result = with_retry(
        lambda: supabase()
        .table("unnichat_backup_queue")
        .select("id", count="exact")
        .in_("status", statuses)
        .limit(1)
        .execute()
    )
    return result.count or 0


def _load_dashboard_data(q: str, page: int) -> dict:
    """Todas as chamadas bloqueantes ao Supabase pro /dashboard, pra rodar
    em thread separada (run_in_threadpool) e não travar o event loop."""
    totals = with_retry(lambda: supabase().table("backup_totals").select("*").single().execute()).data or {}

    pending_count = queue_count(["pending", "processing"])
    error_count = queue_count(["error"])

    query = supabase().table("contact_backup_summary").select("*", count="exact")
    if q:
        query = query.or_(f"phone_number.ilike.%{q}%,contact_name.ilike.%{q}%")

    start = (page - 1) * PAGE_SIZE
    result = with_retry(lambda: query.order("last_message_date", desc=True).range(start, start + PAGE_SIZE - 1).execute())
    matched_count = result.count or 0
    total_pages = max(1, -(-matched_count // PAGE_SIZE))  # ceil div

    return {
        "total_contatos": totals.get("total_contatos", 0),
        "total_mensagens": totals.get("total_mensagens", 0),
        "total_midias": totals.get("total_midias", 0),
        "pending_count": pending_count,
        "error_count": error_count,
        "rows": result.data,
        "matched_count": matched_count,
        "total_pages": total_pages,
    }


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard(
    q: str = Query(default=""),
    page: int = Query(default=1, ge=1),
    _: None = Depends(require_dashboard_auth),
):
    q = q.strip()
    data = await run_in_threadpool(_load_dashboard_data, q, page)
    total_contatos = data["total_contatos"]
    total_mensagens = data["total_mensagens"]
    total_midias = data["total_midias"]
    pending_count = data["pending_count"]
    error_count = data["error_count"]
    rows = data["rows"]
    matched_count = data["matched_count"]
    total_pages = data["total_pages"]

    q_param = f"&q={html.escape(q)}" if q else ""
    prev_link = f'<a href="/dashboard?page={page - 1}{q_param}">&larr; Anterior</a>' if page > 1 else '<a class="disabled">&larr; Anterior</a>'
    next_link = (
        f'<a href="/dashboard?page={page + 1}{q_param}">Próxima &rarr;</a>'
        if page < total_pages
        else '<a class="disabled">Próxima &rarr;</a>'
    )

    rows_html = ""
    for c in rows:
        phone = c.get("phone_number") or "-"
        name = c.get("contact_name") or "-"
        course = c["course"]
        pill_class = COURSE_PILL_CLASS.get(course, "neutral")
        rows_html += f"""
        <tr>
            <td class="numero">{html.escape(phone)}</td>
            <td>{html.escape(name)}</td>
            <td><span class="bs-pill {pill_class}">{COURSE_LABELS.get(course, course)}</span></td>
            <td>{c["message_count"]}</td>
            <td>{c["media_count"]}</td>
            <td>{html.escape(c.get("contact_created_at") or "-")}</td>
            <td>{html.escape(c.get("last_message_date") or "-")}</td>
            <td><a class="bs-download-btn" href="/dashboard/download/{course}/{c['contact_id']}"><i class="ti ti-download"></i> Baixar</a></td>
        </tr>
        """

    return f"""
    <html>
    <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Backups Unnichat</title>
        <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/@tabler/icons-webfont@3.31.0/dist/tabler-icons.min.css">
        <style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');

:root {{
  --ink: #1f2330; --ink-muted: #6b7280; --ink-subtle: #9ca3af;
  --bg: #f1f3f5; --surface: #f6f7fb; --card: #ffffff;
  --border: #e5e7eb; --border-s: #d1d5db;
  --accent: #374151; --accent-bg: #f3f4f6;
  --success: #31c16c; --success-bg: #f0fdf4;
  --warning: #f4b740; --warning-bg: #fffbeb;
  --danger: #f05454; --danger-bg: #fef2f2;
  --info: #2f5ee3; --info-bg: #eef2ff;
  --r-md: 8px; --r-lg: 12px; --r-xl: 16px;
  --sh-sm: 0 1px 3px rgba(20,26,52,.08);
  --sh-md: 0 4px 12px rgba(20,26,52,.10);
}}
* {{ box-sizing: border-box; }}
body {{ margin:0; font-family:'Inter','Segoe UI',system-ui,sans-serif; background:var(--bg); color:var(--ink); }}
.hdr {{ background:#fff; padding:20px 32px; border-bottom:1px solid var(--border); box-shadow:var(--sh-sm); }}
.hdr h1 {{ font-size:20px; font-weight:800; margin:0 0 2px; }}
.hdr p {{ font-size:13px; color:var(--ink-muted); margin:0; }}
.content {{ padding:28px 32px; }}

.kpi-grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(180px,1fr)); gap:14px; margin-bottom:24px; }}
.kpi {{ background:var(--card); border-radius:var(--r-lg); padding:16px 18px; box-shadow:var(--sh-sm); }}
.kpi-label {{ font-size:10px; font-weight:700; text-transform:uppercase; letter-spacing:.06em; color:var(--ink-muted); }}
.kpi-value {{ font-size:26px; font-weight:800; margin-top:4px; }}

.info-box {{ background:var(--card); border-radius:var(--r-lg); box-shadow:var(--sh-sm); padding:20px; }}

.filter-wrap {{ position:relative; display:inline-flex; align-items:center; margin-bottom:16px; }}
.filter-wrap .ti-search {{ position:absolute; left:12px; color:var(--ink-subtle); font-size:14px; pointer-events:none; }}
.filter-input {{ padding:9px 14px 9px 34px; font-size:13px; border:1px solid var(--border-s); border-radius:var(--r-md); outline:none; width:280px; font-family:inherit; color:var(--ink); background:#fff; }}
.filter-input:focus {{ border-color:var(--accent); }}

.table-wrap {{ border:1px solid var(--border); border-radius:var(--r-lg); overflow:hidden; }}
table {{ width:100%; border-collapse:collapse; font-size:13px; }}
th {{ background:var(--accent); color:#fff; padding:10px 12px; text-align:left; font-size:11px; font-weight:700; text-transform:uppercase; letter-spacing:.04em; }}
td {{ padding:10px 12px; border-bottom:1px solid var(--border); vertical-align:middle; }}
tr:last-child td {{ border-bottom:none; }}
tbody tr:nth-child(odd) td {{ background:#f9fafb; }}
tr:hover td {{ background:var(--accent-bg) !important; }}
.numero {{ font-family:'Courier New',monospace; }}

.bs-pill {{ display:inline-block; padding:2px 10px; border-radius:999px; font-size:11px; font-weight:700; color:#fff; white-space:nowrap; }}
.bs-pill.info {{ background:var(--info); }}
.bs-pill.warning {{ background:var(--warning); color:#1a1a2e; }}
.bs-pill.danger {{ background:var(--danger); }}
.bs-pill.neutral {{ background:var(--border-s); color:var(--ink); }}

.bs-download-btn {{ display:inline-flex; align-items:center; gap:5px; font-size:12px; font-weight:700; color:var(--accent); text-decoration:none; padding:5px 10px; border:1px solid var(--border-s); border-radius:999px; transition:background .12s; }}
.bs-download-btn:hover {{ background:var(--accent-bg); }}

.empty {{ padding:8px; color:var(--ink-muted); font-size:13px; }}

.filter-form {{ display:flex; align-items:center; gap:10px; margin-bottom:16px; }}
.filter-clear {{ font-size:12px; color:var(--ink-muted); text-decoration:none; }}
.filter-clear:hover {{ color:var(--accent); }}

.pagination {{ display:flex; align-items:center; justify-content:space-between; margin-top:14px; font-size:12px; color:var(--ink-muted); }}
.pagination a {{ color:var(--accent); text-decoration:none; font-weight:700; padding:6px 12px; border:1px solid var(--border-s); border-radius:var(--r-md); }}
.pagination a.disabled {{ pointer-events:none; opacity:.35; }}
.pagination a:hover {{ background:var(--accent-bg); }}
        </style>
    </head>
    <body>
        <div class="hdr">
            <h1>Backups Unnichat</h1>
            <p>Conversas arquivadas por tag de backup (INSS / TJ / BB)</p>
        </div>
        <div class="content">
            <div class="kpi-grid">
                <div class="kpi"><div class="kpi-label">Contatos arquivados</div><div class="kpi-value">{total_contatos}</div></div>
                <div class="kpi"><div class="kpi-label">Mensagens</div><div class="kpi-value">{total_mensagens}</div></div>
                <div class="kpi"><div class="kpi-label">Mídias (áudio/vídeo/imagem)</div><div class="kpi-value">{total_midias}</div></div>
                <div class="kpi"><div class="kpi-label">Na fila</div><div class="kpi-value">{pending_count}</div></div>
                <div class="kpi"><div class="kpi-label">Com erro</div><div class="kpi-value">{error_count}</div></div>
            </div>

            <div class="info-box">
                <form class="filter-form" method="get" action="/dashboard">
                    <div class="filter-wrap">
                        <i class="ti ti-search"></i>
                        <input class="filter-input" name="q" type="text" value="{html.escape(q)}" placeholder="Buscar por número ou nome...">
                    </div>
                    {f'<a class="filter-clear" href="/dashboard">limpar busca</a>' if q else ''}
                </form>
                <div class="table-wrap">
                    <table>
                        <thead>
                            <tr>
                                <th>Telefone</th><th>Nome</th><th>Curso</th>
                                <th>Mensagens</th><th>Mídias</th>
                                <th>Contato criado em</th><th>Última mensagem</th><th></th>
                            </tr>
                        </thead>
                        <tbody id="rows">
                            {rows_html or '<tr><td colspan="8" class="empty">Nenhum backup encontrado.</td></tr>'}
                        </tbody>
                    </table>
                </div>
                <div class="pagination">
                    <span>Página {page} de {total_pages} ({matched_count} contato{'s' if matched_count != 1 else ''}{' encontrados' if q else ' no total'})</span>
                    <div>{prev_link} {next_link}</div>
                </div>
            </div>
        </div>
    </body>
    </html>
    """


def _build_contact_zip(course: str, contact_id: str) -> tuple[io.BytesIO, str]:
    messages = with_retry(
        lambda: supabase()
        .table("unnichat_message_backups")
        .select("*")
        .eq("course", course)
        .eq("contact_id", contact_id)
        .order("message_date")
        .execute()
    ).data
    if not messages:
        raise HTTPException(status_code=404, detail="nenhum backup encontrado para esse contato")

    phone = messages[0].get("phone_number") or contact_id

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        transcript_lines = []
        for m in messages:
            who = "Atendente" if m["sender_by"] == "user" else "Cliente"
            line = f"[{m['message_date']}] {who} ({m['message_type']})"
            if m.get("text_content"):
                line += f": {m['text_content']}"
            transcript_lines.append(line)

            if m.get("storage_path"):
                file_bytes = with_retry(lambda m=m: supabase().storage.from_(SUPABASE_BUCKET).download(m["storage_path"]))
                zf.writestr(m["storage_path"].split("/")[-1], file_bytes)

        zf.writestr("conversa.txt", "\n".join(transcript_lines))

    zip_buffer.seek(0)
    return zip_buffer, f"{course}_{phone}.zip"


@app.get("/dashboard/download/{course}/{contact_id}")
async def download_contact(course: str, contact_id: str, _: None = Depends(require_dashboard_auth)):
    zip_buffer, filename = await run_in_threadpool(_build_contact_zip, course, contact_id)
    return StreamingResponse(
        zip_buffer,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )
