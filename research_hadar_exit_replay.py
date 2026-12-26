"""Offline comparison over exported Hadar-approved alerts and HL trade bars.

No network, credentials, signing, exchange API, database writes or live
runtime integration. Same chronological signals and shared XRP lane for each
variant. This is order-touch simulation, not claimed historical execution.
"""
from dataclasses import dataclass, asdict
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import argparse
import csv
import json
import math

SOL='SFF1361_SOL_RECENT'
LI='XRP_LIQUIDITY_RAW_INVERSE'
R='R2732_XRP_SHORT_NY_WEEKDAYS_LOCK'
RULES=(SOL,LI,R)
NY=ZoneInfo('America/New_York')
# Official NYSE holiday calendar 2026, full-day closures only.
# https://www.nyse.com/trade/hours-calendars
NYSE_2026=frozenset(date.fromisoformat(x) for x in (
    '2026-01-01','2026-01-19','2026-02-16','2026-04-03','2026-05-25',
    '2026-06-19','2026-07-03','2026-09-07','2026-11-26','2026-12-25'))
FEE=.00045
MINUTE=60
START_BALANCE=100.0
RISK=.05

def epoch(x):
    t=datetime.fromisoformat(x.replace('Z','+00:00'))
    if t.tzinfo is None: raise ValueError('timezone required')
    return t.timestamp()

def minute_after(t):
    return (math.floor(t/MINUTE)+1)*MINUTE

def holiday(t):
    day=datetime.fromtimestamp(t,timezone.utc).astimezone(NY).date()
    if day.year!=2026: raise ValueError('NYSE calendar outside verified 2026 coverage')
    return day in NYSE_2026

@dataclass
class Position:
    rule:str
    oid:str
    avg:float
    qty:float
    remaining:float
    stop:float
    take:float
    trigger:float|None=None
    lock:float|None=None
    partial:float|None=None
    locked:bool=False
    partial_done:bool=False
    realized:float=0.0
    funding_notional_hours:float=0.0
    entry_at:int=0
    last_bar_at:int|None=None

    def protection(self):
        return [dict(leg='STOP',price=self.stop,qty=self.remaining,reduce_only=True),
                dict(leg='TAKE_PROFIT',price=self.take,qty=self.remaining,reduce_only=True)] if self.remaining>1e-10 else []

    def reduce(self, qty, price):
        if not 0<qty<=self.remaining+1e-10 or price<=0:
            raise ValueError('invalid reduce-only quantity')
        qty=min(qty,self.remaining)
        pnl=qty*(self.avg-price)-qty*price*FEE
        self.remaining=max(0.0,self.remaining-qty)
        self.realized+=pnl
        return pnl

    def step(self, bar, at):
        """Old barriers first; a lock caused by this closed bar is for next bar."""
        if self.remaining<=1e-10 or (self.last_bar_at is not None and at<=self.last_bar_at):
            return []
        self.last_bar_at=at
        o,h,l,c=bar
        events=[]
        # Stop wins uncertain intraminute ordering. Gap through stop pays open.
        if h>=self.stop:
            price=max(o,self.stop)
            events.append(('STOP',self.reduce(self.remaining,price)))
            return events
        if self.partial is not None and not self.partial_done and l<=self.partial:
            events.append(('PARTIAL',self.reduce(min(self.qty/2,self.remaining),self.partial)))
            self.partial_done=True
        if self.remaining>1e-10 and l<=self.take:
            events.append(('TAKE',self.reduce(self.remaining,self.take)))
        if self.remaining>1e-10 and not self.locked and self.trigger is not None and l<=self.trigger:
            self.stop=min(self.stop,self.lock)
            self.locked=True
            events.append(('LOCK',0.0))
        return events

@dataclass(frozen=True)
class Variant:
    name:str
    sol_lock:bool=False
    li_cap:float|None=None
    li_reversal:bool=False
    r_holidays:bool=False
    r_partial:float|None=None

VARIANTS=(Variant('baseline'),Variant('sol_lock',sol_lock=True),
    Variant('li_cap_0.8',li_cap=.008),Variant('li_cap_1.25',li_cap=.0125),
    Variant('li_reversal',li_reversal=True),Variant('r_holidays',r_holidays=True),
    Variant('r_partial_2',r_partial=.02),Variant('r_partial_2.5',r_partial=.025))

def confirmation_at(signal, bars):
    """Assumption: first fully closed down candle after receipt, lower close
    than its preceding closed candle; no new entry permission after expiry."""
    received=epoch(signal['delivered_at'])
    end=epoch(signal['payload']['expires_at'])
    t=minute_after(received)
    while t+60<end:
        cur,prev=bars.get(t),bars.get(t-60)
        if cur and prev and cur[3]<cur[0] and cur[3]<prev[3]:
            return t+60
        t+=60
    return None

def build_position(signal, fill, t, bal, variant):
    p=signal['payload'];rule=p['rule_id']
    entry=float(p['entry']);stop=float(p['stop']);take=float(p['take_profit'])
    # Risk based on frozen plan, not retrospectively re-sizing after a fill.
    qty=bal*RISK/(stop-entry)
    trigger=lock=partial=None
    if rule==SOL and variant.sol_lock:
        trigger=fill*(1-.0125);lock=fill*(1-.0035)
    if rule==LI and variant.li_cap is not None:
        take=max(take,fill*(1-variant.li_cap))
    if rule==R:
        trigger=float(p['policy']['lock_trigger_price'])
        lock=float(p['policy']['locked_stop'])
        if variant.r_partial is not None:
            partial=fill*(1-variant.r_partial)
            if partial<=take: partial=None
    return Position(rule,p['occurrence_id'],fill,qty,qty,stop,take,trigger,lock,partial,
                    realized=-qty*fill*FEE,entry_at=t)

def funding_rates(root, all_bars):
    """Actual published hourly rates; traded minute-open is an oracle proxy."""
    result = {}
    for sym, bars in all_bars.items():
        path = root / ('funding-' + sym + '.json')
        rates = {}
        for row in json.loads(path.read_text()):
            stamp = row['time']
            if type(stamp) is not int:
                raise ValueError('INVALID_OR_DUPLICATE_FUNDING_RATE')
            hour = stamp // 3600000 * 3600
            rate = float(row['fundingRate'])
            if (row['coin'] != sym or stamp % 3600000 >= 60000
                    or not math.isfinite(rate) or hour in rates):
                raise ValueError('INVALID_OR_DUPLICATE_FUNDING_RATE')
            rates[hour] = rate
        hours = range((min(bars)+3599)//3600*3600,max(bars)+1,3600)
        if any(t not in rates or t not in bars for t in hours):
            raise ValueError('FUNDING_OR_TIME_BOUND_PRICE_MISSING')
        result[sym] = rates
    return result


def run(signals, cancels, all_bars, variant, *, rates=None):
    # Never let a second allocation in either XRP formula overlap a pending
    # order or live position in the same netted symbol.
    balance={rule:START_BALANCE for rule in RULES}
    stats={rule:dict(signals=0,submitted=0,filled=0,closed=0,partial=0,locks=0,
        blocked_lane=0,blocked_expiry=0,blocked_holiday=0,blocked_reversal=0,
        blocked_terms=0,canceled_pending=0,gaps=0,peak=START_BALANCE,drawdown=0.0,
        fees_funding_notional_hours=0.0,funding_usd=0.0) for rule in RULES}
    scheduled={}
    for signal in signals:
        p=signal['payload'];rule=p['rule_id'];symbol=p['symbol']
        if rule not in stats or p['side']!='SHORT': continue
        stats[rule]['signals']+=1
        if not signal.get('delivered_at'): stats[rule]['blocked_expiry']+=1;continue
        t=minute_after(epoch(signal['delivered_at']))
        if rule==LI and variant.li_reversal:
            t=confirmation_at(signal,all_bars[symbol])
            if t is None:stats[rule]['blocked_reversal']+=1;continue
        if t>=epoch(p['expires_at']):
            stats[rule]['blocked_expiry']+=1;continue
        if rule==R and variant.r_holidays and holiday(t):
            stats[rule]['blocked_holiday']+=1;continue
        scheduled.setdefault(t,[]).append(signal)
    pending={};positions={};last={}
    clocks=sorted(set().union(*[set(b) for b in all_bars.values()]))
    for t in clocks:
        for symbol,bars in all_bars.items():
            bar=bars.get(t)
            if not bar:
                if symbol in pending or symbol in positions:
                    rule=(positions[symbol].rule if symbol in positions else pending[symbol]['payload']['rule_id'])
                    stats[rule]['gaps']+=1
                for sig in scheduled.get(t,[]):
                    if sig['payload']['symbol']==symbol:stats[sig['payload']['rule_id']]['gaps']+=1
                continue
            o,h,l,c=bar
            last[symbol]=c
            # Only facts known at the opening of this minute determine whether
            # an existing pending order is retired and a new order can enter.
            if symbol in pending:
                sig=pending[symbol];p=sig['payload'];rule=p['rule_id']
                cancel=cancels.get(p['occurrence_id'],math.inf)
                expiry=epoch(p['policy']['pending_expires_at']) if p['policy'].get('pending_expires_at') else math.inf
                if rule==LI and variant.li_reversal:expiry=min(expiry,epoch(p['expires_at']))
                if min(cancel,expiry)<=t or (rule==R and variant.r_holidays and holiday(t)) or not float(p['take_profit'])<o<float(p['stop']):
                    stats[rule]['canceled_pending']+=1;del pending[symbol]
            for sig in sorted((s for s in scheduled.get(t,[]) if s['payload']['symbol']==symbol),
                              key=lambda s: (s['delivered_at'],s['payload']['occurrence_id'])):
                p=sig['payload'];rule=p['rule_id']
                if symbol in positions or symbol in pending:
                    stats[rule]['blocked_lane']+=1;continue
                if not float(p['take_profit'])<o<float(p['stop']) or balance[rule]<=0 or cancels.get(p['occurrence_id'],math.inf)<=t:
                    stats[rule]['blocked_terms']+=1;continue
                pending[symbol]=sig;stats[rule]['submitted']+=1
            if symbol in positions:
                pos=positions[symbol]
                if t%3600==0:
                    pos.funding_notional_hours+=pos.remaining*o
                    if rates is not None:
                        # Positive published rate is a receipt for SHORT. Only
                        # prior-minute exposure is assumed present at hour-end.
                        payment = pos.remaining * o * rates[symbol][t]
                        balance[pos.rule] += payment
                        stats[pos.rule]['funding_usd'] += payment
                for kind,pnl in pos.step(bar,t):
                    balance[pos.rule]+=pnl
                    stats[pos.rule]['partial']+=kind=='PARTIAL'
                    stats[pos.rule]['locks']+=kind=='LOCK'
                if pos.remaining<=1e-10:
                    stats[pos.rule]['closed']+=1
                    stats[pos.rule]['fees_funding_notional_hours']+=pos.funding_notional_hours
                    del positions[symbol]
            if symbol in pending:
                sig=pending[symbol];p=sig['payload'];rule=p['rule_id']
                cancel=cancels.get(p['occurrence_id'],math.inf)
                expiry=epoch(p['policy']['pending_expires_at']) if p['policy'].get('pending_expires_at') else math.inf
                if rule==LI and variant.li_reversal:expiry=min(expiry,epoch(p['expires_at']))
                marketable=o>=float(p['entry'])
                # Partial-minute limit touches after a cancel/deadline cannot
                # prove order of events; a known marketable open precedes them.
                if not marketable and (min(cancel,expiry)<t+60 or
                    (rule==LI and l<=float(p['original_target']))):
                    stats[rule]['canceled_pending']+=1;del pending[symbol]
                elif h>=float(p['entry']):
                    fill=max(o,float(p['entry']))
                    if fill>=float(p['stop']) or fill<=float(p['take_profit']):
                        stats[rule]['canceled_pending']+=1;del pending[symbol]
                    else:
                        pos=build_position(sig,fill,t,balance[rule],variant)
                        balance[rule]+=pos.realized;stats[rule]['filled']+=1
                        positions[symbol]=pos;del pending[symbol]
                        if marketable:
                            events=pos.step(bar,t)
                        elif h>=pos.stop:
                            pos.last_bar_at=t
                            events=[('STOP',pos.reduce(pos.remaining,pos.stop))]
                        else:
                            # Intraminute limit fill: never credit favorable
                            # extrema that might have preceded the actual fill.
                            pos.last_bar_at=t
                            events=[]
                        for kind,pnl in events:
                            balance[rule]+=pnl
                            stats[rule]['partial']+=kind=='PARTIAL'
                            stats[rule]['locks']+=kind=='LOCK'
                        if pos.remaining<=1e-10:
                            stats[rule]['closed']+=1;del positions[symbol]
                elif l<=float(p['take_profit']) or h>=float(p['stop']):
                    stats[rule]['canceled_pending']+=1;del pending[symbol]
        for rule in RULES:
            equity=balance[rule]+sum(pos.remaining*(pos.avg-last[sym])-pos.remaining*last[sym]*FEE
                for sym,pos in positions.items() if pos.rule==rule)
            stats[rule]['peak']=max(stats[rule]['peak'],equity)
            stats[rule]['drawdown']=max(stats[rule]['drawdown'],(stats[rule]['peak']-equity)/stats[rule]['peak'])
    for rule in RULES:
        active=[(sym,pos) for sym,pos in positions.items() if pos.rule==rule]
        equity=balance[rule]+sum(pos.remaining*(pos.avg-last[sym])-pos.remaining*last[sym]*FEE for sym,pos in active)
        hours=stats[rule]['fees_funding_notional_hours']+sum(pos.funding_notional_hours for _,pos in active)
        stats[rule].update(net_before_funding=round(equity-START_BALANCE,4) if rates is None else None,
            net_after_funding=round(equity-START_BALANCE,4) if rates is not None else None,
            funding_usd=round(stats[rule]['funding_usd'],6),
            realized_before_funding=round(balance[rule]-START_BALANCE,4) if rates is None else None,
            realized_after_funding=round(balance[rule]-START_BALANCE,4) if rates is not None else None,
            estimated_open=len(active),pending=sum(s['payload']['rule_id']==rule for s in pending.values()),
            funding_notional_hours=round(hours,4),
            sensitivity_minus_1bp_hour=round(equity-START_BALANCE-hours*.0001,4) if rates is None else None,
            sensitivity_plus_1bp_hour=round(equity-START_BALANCE+hours*.0001,4) if rates is None else None,
            drawdown_pct=round(100*stats[rule]['drawdown'],4))
    return stats

def read_exports(root):
    signals=json.loads((root/'hadar-signals.json').read_text())
    cancels={}
    for x in json.loads((root/'hadar-cancel.json').read_text()):
        if x['delivered_at']:cancels[x['occurrence_id']]=min(cancels.get(x['occurrence_id'],math.inf),epoch(x['delivered_at']))
    all_bars={}
    for sym in ('SOL','XRP'):
        bars={}
        for f in sorted(root.glob(sym+'-*.csv')):
            with f.open() as stream:
                for time,o,h,l,c in csv.reader(stream):
                    t=int(time);v=tuple(map(float,(o,h,l,c)))
                    if t in bars:raise ValueError('duplicate bar')
                    if not (0<v[2]<=min(v[0],v[3])<=max(v[0],v[3])<=v[1]):raise ValueError('invalid price bar')
                    bars[t]=v
        all_bars[sym]=bars
    return signals,cancels,all_bars

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('exports',type=Path)
    parser.add_argument('--funding',action='store_true',help='Require actual complete hourly rate exports')
    args=parser.parse_args()
    sigs,cancels,bars=read_exports(args.exports)
    rates=funding_rates(args.exports,bars) if args.funding else None
    print(json.dumps({v.name:run(sigs,cancels,bars,v,rates=rates) for v in VARIANTS},indent=2))

if __name__=='__main__':main()
