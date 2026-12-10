import os, time, asyncio, itertools
from collections import defaultdict
from datetime import datetime, timezone, timedelta

import aiohttp
import discord
from discord import app_commands

# ---------- CONFIG (variables de entorno) ----------
TOKEN = os.environ["DISCORD_TOKEN"]
KEY = os.environ["ODDS_API_KEY"]
BANKROLL = float(os.getenv("BANKROLL", "1000"))
REGIONS = os.getenv("REGIONS", "us,eu,uk")
WINDOW_HOURS = int(os.getenv("WINDOW_HOURS", "48"))   # solo partidos de las proximas X horas
MIN_EDGE = float(os.getenv("MIN_EDGE", "0.02"))       # ventaja minima 2%
MIN_BOOKS = int(os.getenv("MIN_BOOKS", "3"))          # casas minimas para estimar prob. justa
EXTRA = os.getenv("EXTRA_MARKETS", "1") == "1"        # corners, tarjetas, tiros (gasta mas creditos)
MAX_EXTRA_EVENTS = int(os.getenv("MAX_EXTRA_EVENTS", "15"))
KELLY_FRACTION = 0.25
MAX_STAKE_PCT = 0.03                                  # tope 3% del bankroll por apuesta

BASE = "https://api.the-odds-api.com/v4"
CORE = "h2h,totals,spreads,btts,draw_no_bet,double_chance"
# Nota: los mercados extra dependen de tu plan en The Odds API.
EXTRA_M = ("alternate_totals,alternate_spreads,alternate_totals_corners,"
           "alternate_totals_cards,player_shots_on_target,player_shots")

cache = {"t": 0, "events": []}


async def api_get(session, path, **params):
    params["apiKey"] = KEY
    async with session.get(BASE + path, params=params) as r:
        if r.status != 200:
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
                d = await api_get(s, f"/sports/{k}/odds", regions=REGIONS,
                                  markets=CORE, oddsFormat="decimal",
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

    cache.update(t=time.time(), events=events)
    return events


def build_candidates(events):
    """Prob. justa = promedio de probs sin margen de todas las casas.
    Valor = mejor cuota disponible vs esa prob. justa."""
    groups = defaultdict(dict)   # key -> {book: {(name, point): price}}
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
        pin = {}   # Pinnacle = casa mas afilada: si esta, es la referencia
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
            if edge < MIN_EDGE or edge > 0.25:   # >25% suele ser linea vieja/error
                continue
            name, pt = oid
            player = k[2]
            label = " ".join(x for x in [player, name, str(pt) if pt is not None else ""] if x)
            cands.append(dict(
                event=e["id"], game=f"{e['home_team']} vs {e['away_team']}",
                league=e["league"], market=k[1], pick=label, fair=fair,
                price=price, book=book, edge=edge, start=e["commence_time"]))
    return cands


def stake_for(p, odds):
    kelly = (p * odds - 1) / (odds - 1)
    return round(BANKROLL * min(MAX_STAKE_PCT, max(0, kelly * KELLY_FRACTION)), 2)


def filt(c, liga):
    return not liga or liga.lower() in c["league"].lower() or liga.lower() in c["game"].lower()


# ---------- DISCORD ----------
class Bot(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)

    async def setup_hook(self):
        await self.tree.sync()


bot = Bot()


@bot.tree.command(name="simple", description="Apuestas simples con mejor valor")
@app_commands.describe(presupuesto="Cuánto dinero quieres meter en total (ej: 100)",
                       liga="Filtro opcional: liga o equipo (ej: premier, madrid)", cantidad="1-10")
async def simple(i: discord.Interaction, presupuesto: float = 0.0, liga: str = "", cantidad: int = 5):
    await i.response.defer(thinking=True)
    cs = [c for c in build_candidates(await load_events()) if filt(c, liga) and c["fair"] >= 0.40]
    cs.sort(key=lambda c: c["edge"], reverse=True)
    if not cs:
        return await i.followup.send("No encontré valor claro ahora. Mejor no apostar hoy.")
    picks = cs[:max(1, min(cantidad, 10))]
    total_w = sum(c["edge"] for c in picks)
    out = ["**Simples con valor**"]
    gana_todo = esperado = gastado = 0
    for c in picks:
        if presupuesto > 0:   # reparte tu dinero segun la ventaja de cada apuesta
            stake = round(presupuesto * c["edge"] / total_w, 2)
        else:
            stake = stake_for(c["fair"], c["price"])
        cobro = stake * c["price"]
        gastado += stake; gana_todo += cobro; esperado += stake * c["fair"] * c["price"]
        out.append(f"\n**{c['game']}** ({c['league'].replace('soccer_', '')})\n"
                   f"{c['market']}: **{c['pick']}** @ {c['price']} en {c['book']}\n"
                   f"Prob. justa {c['fair']:.0%} | Ventaja {c['edge']:.1%}\n"
                   f"Metes ${stake:.2f} → cobras ${cobro:.2f} (ganancia ${cobro - stake:.2f})")
    out.append(f"\n**Resumen:** inviertes ${gastado:.2f}. Si ganas TODAS cobras ${gana_todo:.2f}. "
               f"Retorno esperado promedio: ${esperado:.2f}. Puedes perder todo, apuesta solo lo que puedas perder.")
    await i.followup.send("\n".join(out)[:1990])


@bot.tree.command(name="parlay", description="Parlay corto (2-3 patas) con valor")
@app_commands.describe(presupuesto="Cuánto quieres meter al parlay (ej: 20)", patas="2 o 3", liga="Filtro opcional")
async def parlay(i: discord.Interaction, presupuesto: float = 0.0, patas: int = 3, liga: str = ""):
    await i.response.defer(thinking=True)
    patas = max(2, min(patas, 3))
    pool = [c for c in build_candidates(await load_events()) if filt(c, liga) and c["fair"] >= 0.55]
    pool.sort(key=lambda c: c["edge"], reverse=True)
    pool = pool[:10]
    best = []
    for combo in itertools.combinations(pool, patas):
        if len({c["event"] for c in combo}) < patas:   # 1 pata por partido (evita correlacion)
            continue
        p = o = 1
        for c in combo:
            p *= c["fair"]; o *= c["price"]
        best.append((p * o - 1, p, o, combo))
    best.sort(key=lambda x: x[0], reverse=True)
    if not best:
        return await i.followup.send("No hay combinaciones con valor ahora. Mejor esperar.")
    out = [f"**Parlays de {patas} patas**"]
    for ev, p, o, combo in best[:3]:
        stake = presupuesto if presupuesto > 0 else stake_for(p, o)
        out.append(f"\n__Cuota {o:.2f} | Prob. {p:.0%} | EV {ev:+.1%}__\n"
                   f"Metes ${stake:.2f} → cobras ${stake * o:.2f} (ganancia ${stake * (o - 1):.2f})")
        for c in combo:
            out.append(f"- {c['game']}: **{c['pick']}** ({c['market']}) @ {c['price']} {c['book']}")
    await i.followup.send("\n".join(out)[:1990])


@bot.tree.command(name="bankroll", description="Cambia tu bankroll")
async def bankroll(i: discord.Interaction, monto: float):
    global BANKROLL
    BANKROLL = monto
    await i.response.send_message(f"Bankroll: ${monto:.2f}. Máx por apuesta: ${monto * MAX_STAKE_PCT:.2f}")


bot.run(TOKEN)
