import os, json, time, asyncio, itertools
from collections import defaultdict
from datetime import datetime, timezone, timedelta, time as dtime
from zoneinfo import ZoneInfo

import aiohttp
import discord
from discord import app_commands
from discord.ext import tasks

# ================= CONFIG (variables de entorno) =================
TOKEN = os.environ["DISCORD_TOKEN"]
KEY = os.environ["ODDS_API_KEY"]
DEFAULT_BANKROLL = float(os.getenv("BANKROLL", "100"))
REGIONS = os.getenv("REGIONS", "eu")                  # "eu" incluye Pinnacle (1 credito por mercado)
MARKETS = os.getenv("MARKETS", "h2h,totals,spreads")  # mas mercados = mas creditos
WINDOW_HOURS = int(os.getenv("WINDOW_HOURS", "48"))
MIN_EDGE = float(os.getenv("MIN_EDGE", "0.02"))
MIN_BOOKS = int(os.getenv("MIN_BOOKS", "3"))
EXTRA = os.getenv("EXTRA_MARKETS", "0") == "1"
MAX_EXTRA_EVENTS = int(os.getenv("MAX_EXTRA_EVENTS", "15"))
KELLY_FRACTION = 0.25
MAX_STAKE_PCT = 0.03

DATA_DIR = os.getenv("DATA_DIR", ".")                 # en Railway: /data (volumen)
TZ = ZoneInfo(os.getenv("TZ_NAME", "America/Mexico_City"))
DAILY_HOUR = int(os.getenv("DAILY_HOUR", "9"))
DAILY_CHANNEL = int(os.getenv("DAILY_CHANNEL_ID", "0"))
ALERT_CHANNEL = int(os.getenv("ALERT_CHANNEL_ID", "0"))
ALERT_HOURS = float(os.getenv("ALERT_HOURS", "6"))
ALERT_EDGE = float(os.getenv("ALERT_EDGE", "0.06"))

BASE = "https://api.the-odds-api.com/v4"
EXTRA_M = ("alternate_totals,alternate_spreads,alternate_totals_corners,"
           "alternate_totals_cards,player_shots_on_target,player_shots")

cache = {"t": 0, "events": [], "leagues": 0}
STATE = {"remaining": "?", "last_error": "ninguno"}


# ================= BASE DE DATOS (archivo JSON) =================
DB_PATH = os.path.join(DATA_DIR, "bets.json")


def db_load():
    try:
        with open(DB_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"users": {}, "bets": [], "next_id": 1, "alerted": []}


def db_save(db):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = DB_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(db, f)
    os.replace(tmp, DB_PATH)


def user(db, uid):
    return db["users"].setdefault(str(uid), {"bankroll": DEFAULT_BANKROLL, "lim_dia": 0.0, "lim_sem": 0.0})


def profit(b):
    if b["status"] == "ganada":
        return b["stake"] * (b["odds"] - 1)
    if b["status"] == "perdida":
        return -b["stake"]
    return 0.0


def add_bet(db, uid, it):
    b = dict(id=db["next_id"], user=uid, desc=it["desc"], stake=it["stake"], odds=it["odds"],
             tipo=it["tipo"], status="pendiente", ts=datetime.now(timezone.utc).isoformat())
    db["next_id"] += 1
    db["bets"].append(b)
    db_save(db)
    return b["id"]


def exposure(db, uid, since):
    """Perdida neta + dinero en apuestas pendientes desde 'since'."""
    net = pend = 0.0
    for b in db["bets"]:
        if b["user"] != uid or datetime.fromisoformat(b["ts"]) < since:
            continue
        if b["status"] == "pendiente":
            pend += b["stake"]
        else:
            net -= profit(b)
    return max(net, 0) + pend


def check_limits(db, uid, stake):
    u = user(db, uid)
    day = datetime.now(TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    week = day - timedelta(days=day.weekday())
    for nombre, lim, since in (("diario", u["lim_dia"], day), ("semanal", u["lim_sem"], week)):
        if lim > 0:
            exp = exposure(db, uid, since.astimezone(timezone.utc))
            if exp + stake > lim:
                return (f"Bloqueado: con ${stake:.2f} pasarías tu límite {nombre} de ${lim:.2f} "
                        f"(llevas ${exp:.2f} entre pérdidas y apuestas pendientes). Mejor descansa.")
    return None


# ================= API DE CUOTAS =================
async def api_get(session, path, **params):
    params["apiKey"] = KEY
    async with session.get(BASE + path, params=params) as r:
        STATE["remaining"] = r.headers.get("x-requests-remaining", STATE["remaining"])
        if r.status != 200:
            STATE["last_error"] = f"{r.status} en {path.split('/')[-1]}: {(await r.text())[:120]}"
            print("API error:", STATE["last_error"])
            return None
        return await r.json()


async def load_events():
    if time.time() - cache["t"] < 600:      # cache 10 min para ahorrar creditos
        return cache["events"]
    now = datetime.now(timezone.utc)
    limit = now + timedelta(hours=WINDOW_HOURS)
    async with aiohttp.ClientSession() as s:
        sports = await api_get(s, "/sports") or []
        keys = [x["key"] for x in sports
                if x["key"].startswith("soccer_") and x["active"] and not x.get("has_outrights")]
        sem = asyncio.Semaphore(5)

        async def one(k):
            async with sem:
                d = await api_get(s, f"/sports/{k}/odds", regions=REGIONS, markets=MARKETS,
                                  oddsFormat="decimal",
                                  commenceTimeTo=limit.strftime("%Y-%m-%dT%H:%M:%SZ"))
                return [dict(e, league=k) for e in (d or [])]

        events = [e for r in await asyncio.gather(*[one(k) for k in keys]) for e in r]

        if EXTRA:
            events.sort(key=lambda e: e["commence_time"])

            async def extra(e):
                async with sem:
                    d = await api_get(s, f"/sports/{e['league']}/events/{e['id']}/odds",
                                      regions=REGIONS, markets=EXTRA_M, oddsFormat="decimal")
                    return dict(d, league=e["league"]) if d else None

            more = await asyncio.gather(*[extra(e) for e in events[:MAX_EXTRA_EVENTS]])
            events += [m for m in more if m]

    cache.update(t=time.time(), events=events, leagues=len(keys))
    return events


MERCADOS_ES = {
    "h2h": "Ganador del partido (90 min)",
    "totals": "Goles totales del partido",
    "alternate_totals": "Goles totales del partido",
    "spreads": "Hándicap de goles",
    "alternate_spreads": "Hándicap de goles",
    "btts": "Ambos equipos anotan",
    "draw_no_bet": "Empate no acción (si empatan te devuelven)",
    "double_chance": "Doble oportunidad",
    "alternate_totals_corners": "Tiros de esquina totales",
    "alternate_totals_cards": "Tarjetas totales",
    "player_shots_on_target": "Tiros al arco del jugador",
    "player_shots": "Tiros del jugador",
}
UNIDAD_ES = {"totals": "goles", "alternate_totals": "goles", "alternate_totals_corners": "tiros de esquina",
             "alternate_totals_cards": "tarjetas", "player_shots_on_target": "tiros al arco",
             "player_shots": "tiros"}


def traducir(market, player, name, pt):
    """Devuelve (mercado, selección) en español claro."""
    mercado = MERCADOS_ES.get(market, market)
    if name in ("Over", "Under") and pt is not None:
        txt = f"{'Más' if name == 'Over' else 'Menos'} de {pt:g} {UNIDAD_ES.get(market, '')}".strip()
        return mercado, (f"{player}: {txt}" if player else txt)
    if "spreads" in market and pt is not None:
        return mercado, f"{name} {pt:+g}"
    if name == "Draw":
        name = "Empate"
    elif name in ("Yes", "No"):
        name = "Sí" if name == "Yes" else "No"
    elif market == "h2h":
        name = f"Gana {name}"
    return mercado, (f"{player}: {name}" if player else name)


def build_candidates(events):
    """Prob. justa = Pinnacle sin margen (si esta) o promedio de casas sin margen.
    Valor = mejor cuota disponible vs esa prob. justa."""
    groups = defaultdict(dict)
    meta = {}
    for e in events:
        for b in e.get("bookmakers", []):
            for m in b["markets"]:
                local = defaultdict(dict)
                for o in m["outcomes"]:
                    pt = o.get("point")
                    gp = abs(pt) if (pt is not None and "spreads" in m["key"]) else pt
                    k = (e["id"], m["key"], o.get("description", ""), gp)
                    local[k][(o["name"], pt)] = o["price"]
                    meta[k] = e
                for k, outs in local.items():
                    if len(outs) >= 2:
                        groups[k][b["title"]] = outs

    cands = []
    for k, books in groups.items():
        if len(books) < MIN_BOOKS:
            continue
        ids = max((frozenset(o) for o in books.values()),
                  key=lambda s: sum(frozenset(o) == s for o in books.values()))
        valid = {bk: o for bk, o in books.items() if frozenset(o) == ids}
        if len(valid) < MIN_BOOKS:
            continue
        probs = defaultdict(list)
        pin = {}
        for bk, o in valid.items():
            tot = sum(1 / p for p in o.values())
            for oid, p in o.items():
                probs[oid].append((1 / p) / tot)
                if bk.lower() == "pinnacle":
                    pin[oid] = (1 / p) / tot
        e = meta[k]
        for oid in ids:
            fair = pin.get(oid) or sum(probs[oid]) / len(probs[oid])
            book, price = max(((bk, o[oid]) for bk, o in valid.items()), key=lambda x: x[1])
            edge = fair * price - 1
            if edge < MIN_EDGE or edge > 0.25:
                continue
            name, pt = oid
            mercado, label = traducir(k[1], k[2], name, pt)
            cands.append(dict(
                event=e["id"], game=f"{e['home_team']} vs {e['away_team']}",
                league=e["league"], market=mercado, pick=label, fair=fair,
                price=price, book=book, edge=edge, start=e["commence_time"]))
    return cands


def stake_for(bank, p, odds):
    kelly = (p * odds - 1) / (odds - 1)
    return round(bank * min(MAX_STAKE_PCT, max(0, kelly * KELLY_FRACTION)), 2)


def filt(c, liga):
    return not liga or liga.lower() in c["league"].lower() or liga.lower() in c["game"].lower()


def pick_line(c):
    return f"{c['game']}: **{c['pick']}** ({c['market']}) @ {c['price']} {c['book']}"


def best_parlays(pool, sizes, target=0.0, top=3):
    res = []
    for n in sizes:
        for combo in itertools.combinations(pool, n):
            if len({c["event"] for c in combo}) < n:   # 1 pata por partido
                continue
            p = o = 1
            for c in combo:
                p *= c["fair"]; o *= c["price"]
            res.append((p * o - 1, p, o, combo))
    if target > 0:
        near = [r for r in res if target * 0.8 <= r[2] <= target * 1.25]
        res = near or sorted(res, key=lambda r: abs(r[2] - target))[:top]
    res.sort(key=lambda r: r[0], reverse=True)
    return res[:top]


# ================= UI: BOTONES PARA REGISTRAR =================
class RegView(discord.ui.View):
    def __init__(self, uid, items):
        super().__init__(timeout=3600)
        self.uid = uid
        for n, it in enumerate(items, 1):
            btn = discord.ui.Button(label=f"Registrar {n}", style=discord.ButtonStyle.success, row=(n - 1) // 5)
            btn.callback = self.make_cb(it, btn)
            self.add_item(btn)

    def make_cb(self, it, btn):
        async def cb(inter: discord.Interaction):
            if inter.user.id != self.uid:
                return await inter.response.send_message("Solo quien usó el comando puede registrar.", ephemeral=True)
            db = db_load()
            warn = check_limits(db, inter.user.id, it["stake"])
            if warn:
                return await inter.response.send_message(warn, ephemeral=True)
            bid = add_bet(db, inter.user.id, it)
            btn.disabled = True
            btn.label = f"Registrada #{bid}"
            await inter.response.edit_message(view=self)
        return cb


async def send_long(i, text, view=None):
    parts, cur = [], ""
    for block in text.split("\n\n"):
        if cur and len(cur) + len(block) + 2 > 1900:
            parts.append(cur); cur = block
        else:
            cur = (cur + "\n\n" + block) if cur else block
    parts.append(cur)
    for n, p in enumerate(parts):
        last = n == len(parts) - 1
        await i.followup.send(p, view=view if (last and view) else discord.utils.MISSING)


# ================= BOT =================
class Bot(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)

    async def setup_hook(self):
        await self.tree.sync()
        if DAILY_CHANNEL:
            daily.start()
        if ALERT_CHANNEL and ALERT_HOURS > 0:
            alerts.start()


bot = Bot()
NO_VALUE = "No encontré valor claro ahora. Mejor no apostar hoy."


@bot.tree.command(name="simple", description="Apuestas simples con mejor valor")
@app_commands.describe(presupuesto="Cuánto quieres meter en total (ej: 100)",
                       liga="Filtro opcional: liga o equipo (ej: premier, madrid)", cantidad="1-8")
async def simple(i: discord.Interaction, presupuesto: float = 0.0, liga: str = "", cantidad: int = 5):
    await i.response.defer(thinking=True)
    db = db_load()
    bank = user(db, i.user.id)["bankroll"]
    cs = [c for c in build_candidates(await load_events()) if filt(c, liga) and c["fair"] >= 0.40]
    cs.sort(key=lambda c: c["edge"], reverse=True)
    if not cs:
        return await i.followup.send(NO_VALUE)
    picks = cs[:max(1, min(cantidad, 8))]
    tw = sum(c["edge"] for c in picks)
    blocks, items = ["**Simples con valor**"], []
    gastado = gana = esperado = 0
    for n, c in enumerate(picks, 1):
        stake = round(presupuesto * c["edge"] / tw, 2) if presupuesto > 0 else stake_for(bank, c["fair"], c["price"])
        cobro = stake * c["price"]
        gastado += stake; gana += cobro; esperado += stake * c["fair"] * c["price"]
        items.append(dict(desc=f"{c['game']}: {c['pick']} ({c['market']}) @ {c['price']}",
                          stake=stake, odds=c["price"], tipo="simple"))
        blocks.append(f"**{n}. {c['game']}** ({c['league'].replace('soccer_', '')})\n"
                      f"{c['market']}: **{c['pick']}** @ {c['price']} en {c['book']}\n"
                      f"Prob. justa {c['fair']:.0%} | Ventaja {c['edge']:.1%}\n"
                      f"Metes ${stake:.2f} → cobras ${cobro:.2f} (ganancia ${cobro - stake:.2f})")
    blocks.append(f"**Resumen:** inviertes ${gastado:.2f}. Si ganas TODAS cobras ${gana:.2f}. "
                  f"Retorno esperado promedio: ${esperado:.2f}. Puedes perder todo; apuesta solo lo que puedas perder.")
    await send_long(i, "\n\n".join(blocks), RegView(i.user.id, items))


@bot.tree.command(name="parlay", description="Parlay corto con valor (por patas o por cuota objetivo)")
@app_commands.describe(presupuesto="Cuánto quieres meter (ej: 20)", patas="2 o 3",
                       liga="Filtro opcional", cuota="Cuota objetivo total (ej: 5). Ignora 'patas'")
async def parlay(i: discord.Interaction, presupuesto: float = 0.0, patas: int = 3,
                 liga: str = "", cuota: float = 0.0):
    await i.response.defer(thinking=True)
    db = db_load()
    bank = user(db, i.user.id)["bankroll"]
    pool = [c for c in build_candidates(await load_events()) if filt(c, liga) and c["fair"] >= 0.55]
    pool.sort(key=lambda c: c["edge"], reverse=True)
    sizes = [2, 3, 4] if cuota > 0 else [max(2, min(patas, 3))]
    best = best_parlays(pool[:10], sizes, cuota)
    if not best:
        return await i.followup.send("No hay combinaciones con valor ahora. Mejor esperar.")
    blocks, items = ["**Parlays con valor**"], []
    for n, (ev, p, o, combo) in enumerate(best, 1):
        stake = presupuesto if presupuesto > 0 else stake_for(bank, p, o)
        items.append(dict(desc=" + ".join(f"{c['pick']} ({c['game']})" for c in combo),
                          stake=stake, odds=round(o, 2), tipo="parlay"))
        legs = "\n".join("- " + pick_line(c) for c in combo)
        blocks.append(f"**Opción {n}** | {len(combo)} patas | Cuota {o:.2f} | Prob. {p:.0%} | EV {ev:+.1%}\n{legs}\n"
                      f"Metes ${stake:.2f} → cobras ${stake * o:.2f} (ganancia ${stake * (o - 1):.2f})")
    await send_long(i, "\n\n".join(blocks), RegView(i.user.id, items))


@bot.tree.command(name="pendientes", description="Tus apuestas sin resultado")
async def pendientes(i: discord.Interaction):
    db = db_load()
    mine = [b for b in db["bets"] if b["user"] == i.user.id and b["status"] == "pendiente"]
    if not mine:
        return await i.response.send_message("No tienes apuestas pendientes.", ephemeral=True)
    txt = "\n".join(f"**#{b['id']}** ${b['stake']:.2f} @ {b['odds']} — {b['desc'][:120]}" for b in mine[-10:])
    await i.response.send_message("**Pendientes** (usa /resultado):\n" + txt, ephemeral=True)


@bot.tree.command(name="resultado", description="Marca el resultado de una apuesta")
@app_commands.describe(numero="Número de apuesta (míralo en /pendientes)", estado="Cómo terminó")
@app_commands.choices(estado=[app_commands.Choice(name="Ganada", value="ganada"),
                              app_commands.Choice(name="Perdida", value="perdida"),
                              app_commands.Choice(name="Nula (reembolso)", value="nula")])
async def resultado(i: discord.Interaction, numero: int, estado: app_commands.Choice[str]):
    db = db_load()
    b = next((x for x in db["bets"] if x["id"] == numero and x["user"] == i.user.id), None)
    if not b:
        return await i.response.send_message("No encontré esa apuesta tuya.", ephemeral=True)
    b["status"] = estado.value
    db_save(db)
    await i.response.send_message(f"Apuesta #{numero}: **{estado.name}**. Resultado: ${profit(b):+.2f}", ephemeral=True)


@bot.tree.command(name="historial", description="Tus últimas 10 apuestas")
async def historial(i: discord.Interaction):
    db = db_load()
    mine = [b for b in db["bets"] if b["user"] == i.user.id][-10:]
    if not mine:
        return await i.response.send_message("Aún no has registrado apuestas.", ephemeral=True)
    txt = "\n".join(f"**#{b['id']}** {b['status']} | ${b['stake']:.2f} @ {b['odds']} | {profit(b):+.2f} — {b['desc'][:80]}"
                    for b in mine)
    await i.response.send_message(txt[:1990], ephemeral=True)


@bot.tree.command(name="roi", description="Tus resultados y retorno de inversión")
async def roi(i: discord.Interaction):
    db = db_load()
    mine = [b for b in db["bets"] if b["user"] == i.user.id]
    done = [b for b in mine if b["status"] in ("ganada", "perdida")]
    if not done:
        return await i.response.send_message("Aún no tienes apuestas con resultado.", ephemeral=True)
    staked = sum(b["stake"] for b in done)
    prof = sum(profit(b) for b in done)
    wins = sum(b["status"] == "ganada" for b in done)
    pend = [b for b in mine if b["status"] == "pendiente"]
    lines = [f"**Tus números**",
             f"Apuestas cerradas: {len(done)} | Ganadas: {wins} ({wins / len(done):.0%})",
             f"Invertido: ${staked:.2f} | Ganancia neta: ${prof:+.2f}",
             f"**ROI: {prof / staked:+.1%}**",
             f"Pendientes: {len(pend)} (${sum(b['stake'] for b in pend):.2f})"]
    for t in ("simple", "parlay"):
        sub = [b for b in done if b["tipo"] == t]
        if sub:
            s = sum(b["stake"] for b in sub)
            lines.append(f"{t.capitalize()}s: {len(sub)} | ROI {sum(profit(b) for b in sub) / s:+.1%}")
    await i.response.send_message("\n".join(lines), ephemeral=True)


@bot.tree.command(name="limites", description="Tus topes de pérdida/riesgo (0 = sin tope)")
@app_commands.describe(diario="Máximo por día", semanal="Máximo por semana")
async def limites(i: discord.Interaction, diario: float = -1.0, semanal: float = -1.0):
    db = db_load()
    u = user(db, i.user.id)
    if diario >= 0:
        u["lim_dia"] = diario
    if semanal >= 0:
        u["lim_sem"] = semanal
    db_save(db)
    await i.response.send_message(
        f"Límite diario: ${u['lim_dia']:.2f} | semanal: ${u['lim_sem']:.2f} (0 = sin tope). "
        f"Cuenta pérdidas netas + apuestas pendientes.", ephemeral=True)


@bot.tree.command(name="bankroll", description="Cambia tu bankroll")
async def bankroll(i: discord.Interaction, monto: float):
    db = db_load()
    user(db, i.user.id)["bankroll"] = monto
    db_save(db)
    await i.response.send_message(f"Bankroll: ${monto:.2f}. Máx por apuesta: ${monto * MAX_STAKE_PCT:.2f}", ephemeral=True)


@bot.tree.command(name="estado", description="Diagnóstico: API, créditos y partidos encontrados")
async def estado(i: discord.Interaction):
    await i.response.defer(thinking=True)
    cache["t"] = 0
    events = await load_events()
    cands = build_candidates(events)
    await i.followup.send(
        f"**Estado del bot**\nLigas activas consultadas: {cache['leagues']}\n"
        f"Partidos/registros recibidos: {len(events)}\nPicks con valor (>{MIN_EDGE:.0%}): {len(cands)}\n"
        f"Créditos API restantes: {STATE['remaining']}\nÚltimo error de API: {STATE['last_error']}\n"
        f"Ventana: {WINDOW_HOURS} h | Casas mínimas: {MIN_BOOKS} | Mercados: {MARKETS}")


# ================= TAREAS AUTOMATICAS =================
@tasks.loop(time=dtime(hour=DAILY_HOUR, tzinfo=TZ))
async def daily():
    try:
        ch = bot.get_channel(DAILY_CHANNEL)
        if not ch:
            return
        cands = build_candidates(await load_events())
        singles = sorted([c for c in cands if c["fair"] >= 0.40], key=lambda c: c["edge"], reverse=True)[:5]
        if not singles:
            return await ch.send("**Resumen del día:** no hay valor claro hoy. Mejor no apostar.")
        out = ["**Resumen del día: mejores simples**"]
        for n, c in enumerate(singles, 1):
            out.append(f"{n}. {pick_line(c)} | Prob. {c['fair']:.0%} | Ventaja {c['edge']:.1%}")
        pool = sorted([c for c in cands if c["fair"] >= 0.55], key=lambda c: c["edge"], reverse=True)[:10]
        bp = best_parlays(pool, [2], top=1)
        if bp:
            ev, p, o, combo = bp[0]
            out.append(f"\n**Parlay de 2 patas** (cuota {o:.2f}, prob. {p:.0%})\n" +
                       "\n".join("- " + pick_line(c) for c in combo))
        out.append("\nUsa /simple o /parlay con tu presupuesto. El valor no garantiza ganar.")
        await ch.send("\n".join(out)[:1990])
    except Exception as e:
        print("daily error:", e)


@daily.before_loop
async def _daily_wait():
    await bot.wait_until_ready()


@tasks.loop(hours=ALERT_HOURS if ALERT_HOURS > 0 else 6)
async def alerts():
    try:
        ch = bot.get_channel(ALERT_CHANNEL)
        if not ch:
            return
        db = db_load()
        seen = set(db.get("alerted", []))
        cs = [c for c in build_candidates(await load_events()) if c["edge"] >= ALERT_EDGE and c["fair"] >= 0.40]
        cs.sort(key=lambda c: c["edge"], reverse=True)
        new = [c for c in cs if f"{c['event']}|{c['market']}|{c['pick']}" not in seen][:5]
        if not new:
            return
        db["alerted"] = (db.get("alerted", []) + [f"{c['event']}|{c['market']}|{c['pick']}" for c in new])[-500:]
        db_save(db)
        txt = "**Alerta de valor**\n" + "\n".join(
            f"- {pick_line(c)} | Prob. {c['fair']:.0%} | Ventaja {c['edge']:.1%}" for c in new)
        await ch.send(txt[:1990])
    except Exception as e:
        print("alerts error:", e)


@alerts.before_loop
async def _alerts_wait():
    await bot.wait_until_ready()


if __name__ == "__main__":
    bot.run(TOKEN)
