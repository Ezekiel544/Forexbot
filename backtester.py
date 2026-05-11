import pandas as pd
import numpy as np
import yfinance as yf
import json, ssl, sys, os, pickle
import websocket
from datetime import datetime, timedelta
from threading import Thread, Event

# ════════════════════════════════════════════════════════
#  ELITE FOREX SYSTEM — BACKTESTER + ML TRAINER
#  Usage:
#    python3 bot.py --backtest   → run backtest
#    python3 bot.py --train      → train ML on results
#    python3 bot.py --live       → run live with ML
# ════════════════════════════════════════════════════════

BACKTEST_FILE = "backtest_results.csv"
ML_MODEL_FILE = "ml_model.pkl"
DAYS_BACK     = 730  # 2 years

YAHOO_PAIRS = {
    "XAU_USD":"GC=F", "GBP_JPY":"GBPJPY=X",
    "EUR_USD":"EURUSD=X", "GBP_USD":"GBPUSD=X",
    "BTC_USD":"BTC-USD", "NAS100":"NQ=F",
    "US30":"YM=F", "SPX500":"ES=F"
}

# ════════════════════════════════════════════════════════
#  INDICATORS (shared by backtest + live)
# ════════════════════════════════════════════════════════
def calc_ema(s,p): return s.ewm(span=p,adjust=False).mean()

def calc_rsi(c,p=14):
    d=c.diff(); g=d.where(d>0,0.0).ewm(span=p).mean()
    lo=(-d.where(d<0,0.0)).ewm(span=p).mean()
    return 100-(100/(1+g/lo))

def calc_stoch_rsi(c,p=14,s=3):
    rsi=calc_rsi(c,p)
    mn=rsi.rolling(p).min(); mx=rsi.rolling(p).max()
    k=((rsi-mn)/(mx-mn+1e-10)*100).rolling(s).mean()
    return k

def calc_adx(df,p=14):
    h,l,c=df["high"],df["low"],df["close"]
    pdm=h.diff(); mdm=l.diff()
    pdm=pdm.where((pdm>mdm.abs())&(pdm>0),0.0)
    mdm=mdm.abs().where((mdm.abs()>pdm)&(mdm<0),0.0)
    tr=pd.concat([h-l,(h-c.shift()).abs(),(l-c.shift()).abs()],axis=1).max(axis=1)
    atr=tr.ewm(span=p,adjust=False).mean()
    pdi=100*pdm.ewm(span=p,adjust=False).mean()/atr
    mdi=100*mdm.ewm(span=p,adjust=False).mean()/atr
    dx=100*(pdi-mdi).abs()/(pdi+mdi)
    return dx.ewm(span=p,adjust=False).mean()

def calc_atr(df,p=14):
    h,l,c=df["high"],df["low"],df["close"]
    tr=pd.concat([h-l,(h-c.shift()).abs(),(l-c.shift()).abs()],axis=1).max(axis=1)
    return tr.ewm(span=p,adjust=False).mean()

def calc_macd(c,f=12,s=26,sig=9):
    ml=c.ewm(span=f,adjust=False).mean()-c.ewm(span=s,adjust=False).mean()
    sl=ml.ewm(span=sig,adjust=False).mean()
    return ml,sl

def supertrend(df,p=10,m=3):
    hl=(df["high"]+df["low"])/2
    tr=pd.concat([df["high"]-df["low"],(df["high"]-df["close"].shift()).abs(),(df["low"]-df["close"].shift()).abs()],axis=1).max(axis=1)
    atr=tr.ewm(span=p,adjust=False).mean(); u=hl+m*atr; lo=hl-m*atr
    st=[True]*len(df)
    for i in range(1,len(df)):
        if df["close"].iloc[i]>u.iloc[i-1]: st[i]=True
        elif df["close"].iloc[i]<lo.iloc[i-1]: st[i]=False
        else: st[i]=st[i-1]
    return pd.Series(st,index=df.index)

def premium_discount(df,i,lb=100):
    start=max(0,i-lb)
    h=float(df["high"].iloc[start:i].max())
    l=float(df["low"].iloc[start:i].min())
    if h==l: return 50
    return ((float(df["close"].iloc[i])-l)/(h-l))*100

def detect_ob(df,i):
    if i<3: return False,False
    bull=bear=False
    for j in range(1,min(10,i)):
        cu=df.iloc[i-j-1]; nx=df.iloc[i-j]
        price=float(df["close"].iloc[i])
        if (float(cu["close"])<float(cu["open"]) and float(nx["close"])>float(nx["open"]) and
                (float(nx["close"])-float(nx["open"]))>(float(cu["open"])-float(cu["close"]))*1.5):
            if float(cu["low"])<=price<=float(cu["open"]): bull=True
        if (float(cu["close"])>float(cu["open"]) and float(nx["close"])<float(nx["open"]) and
                (float(nx["open"])-float(nx["close"]))>(float(cu["close"])-float(cu["open"]))*1.5):
            if float(cu["close"])<=price<=float(cu["high"]): bear=True
    return bull,bear

def detect_fvg(df,i):
    if i<3: return False,False
    bull=bear=False; price=float(df["close"].iloc[i])
    for j in range(2,min(20,i)):
        c0=df.iloc[i-j]; c2=df.iloc[i-j+2]
        if float(c2["low"])>float(c0["high"]) and float(c0["high"])<=price<=float(c2["low"]): bull=True
        if float(c2["high"])<float(c0["low"]) and float(c2["high"])<=price<=float(c0["low"]): bear=True
    return bull,bear

# ════════════════════════════════════════════════════════
#  FEATURE EXTRACTION (used by both backtest + ML)
# ════════════════════════════════════════════════════════
def extract_features(df,i):
    """Extract all indicator values at candle i"""
    if i < 210: return None
    sl=df.iloc[:i+1]
    c=sl["close"]
    try:
        ef=float(calc_ema(c,20).iloc[-1])
        es=float(calc_ema(c,50).iloc[-1])
        ea=float(calc_ema(c,200).iloc[-1])
        price=float(c.iloc[-1])
        rsi=float(calc_rsi(c).iloc[-1])
        stoch=float(calc_stoch_rsi(c).iloc[-1])
        adx=float(calc_adx(sl).iloc[-1])
        atr=float(calc_atr(sl).iloc[-1])
        ml,sig=calc_macd(c); macd_hist=float((ml-sig).iloc[-1])
        macd_cross=1 if (float(ml.iloc[-1])>float(sig.iloc[-1]) and float(ml.iloc[-2])<=float(sig.iloc[-2])) else \
                  -1 if (float(ml.iloc[-1])<float(sig.iloc[-1]) and float(ml.iloc[-2])>=float(sig.iloc[-2])) else 0
        st=supertrend(sl); st_bull=1 if st.iloc[-1] else 0
        pd_pct=premium_discount(sl,len(sl)-1)
        ob_bull,ob_bear=detect_ob(sl,len(sl)-1)
        fvg_bull,fvg_bear=detect_fvg(sl,len(sl)-1)

        # EMA alignment
        ema_bull=1 if ef>es>ea else 0
        ema_bear=1 if ef<es<ea else 0

        # RSI divergence
        lb=20
        rsi_series=calc_rsi(c)
        bdiv=1 if (float(c.iloc[-1])<float(c.iloc[-lb]) and float(rsi_series.iloc[-1])>float(rsi_series.iloc[-lb])) else 0
        rdiv=1 if (float(c.iloc[-1])>float(c.iloc[-lb]) and float(rsi_series.iloc[-1])<float(rsi_series.iloc[-lb])) else 0

        return {
            "price":price,"ema_bull":ema_bull,"ema_bear":ema_bear,
            "rsi":rsi,"stoch_rsi":stoch,"adx":adx,"atr":atr,
            "macd_hist":macd_hist,"macd_cross":macd_cross,
            "supertrend":st_bull,"pd_pct":pd_pct,
            "ob_bull":int(ob_bull),"ob_bear":int(ob_bear),
            "fvg_bull":int(fvg_bull),"fvg_bear":int(fvg_bear),
            "rsi_div_bull":bdiv,"rsi_div_bear":rdiv,
            "price_vs_ea":(price-ea)/max(ea,1)*100,
        }
    except: return None

def calc_confluence_score(features, signal):
    """Calculate confluence score from features"""
    score=0
    if signal=="BUY":
        score+=3 if features["ema_bull"] else 0
        score+=2 if features["adx"]>25 else 0
        score+=1 if features["rsi"]<50 else 0
        score+=1 if features["stoch_rsi"]<30 else 0
        score+=1 if features["ob_bull"] else 0
        score+=1 if features["fvg_bull"] else 0
        score+=1 if features["rsi_div_bull"] else 0
        score+=1 if features["macd_cross"]==1 else 0
        score+=1 if features["supertrend"]==1 else 0
        score+=1 if features["pd_pct"]<40 else 0
    else:
        score+=3 if features["ema_bear"] else 0
        score+=2 if features["adx"]>25 else 0
        score+=1 if features["rsi"]>50 else 0
        score+=1 if features["stoch_rsi"]>70 else 0
        score+=1 if features["ob_bear"] else 0
        score+=1 if features["fvg_bear"] else 0
        score+=1 if features["rsi_div_bear"] else 0
        score+=1 if features["macd_cross"]==-1 else 0
        score+=1 if features["supertrend"]==0 else 0
        score+=1 if features["pd_pct"]>60 else 0
    return score

# ════════════════════════════════════════════════════════
#  BACKTESTER
# ════════════════════════════════════════════════════════
def run_backtest():
    print("\n"+"="*60)
    print("  BACKTESTER — 2 YEARS OF DATA")
    print("="*60)

    all_trades = []
    total_pairs = len(YAHOO_PAIRS)

    for idx,(pair_name,symbol) in enumerate(YAHOO_PAIRS.items()):
        print(f"\n  [{idx+1}/{total_pairs}] Backtesting {pair_name}...")
        try:
            # Yahoo only allows 15m for last 60 days
            # Use 1h for 2 years — still gives excellent results
            df = yf.download(symbol, period="2y", interval="1h", progress=False)
            if df is None or df.empty:
                # fallback to daily
                df = yf.download(symbol, period="2y", interval="1d", progress=False)
            if df is None or df.empty:
                print(f"  No data for {pair_name}"); continue
            df.columns=[c[0].lower() if isinstance(c,tuple) else c.lower() for c in df.columns]
            df=df[["open","high","low","close","volume"]].dropna().reset_index(drop=True)
            print(f"  Got {len(df)} candles")
        except Exception as e:
            print(f"  Error: {e}"); continue

        pair_trades=[]
        i=210
        while i<len(df)-10:
            features=extract_features(df,i)
            if features is None: i+=1; continue

            # Determine signal direction
            if features["ema_bull"] and features["adx"]>25: signal="BUY"
            elif features["ema_bear"] and features["adx"]>25: signal="SELL"
            else: i+=4; continue

            score=calc_confluence_score(features,signal)
            if score<5: i+=4; continue

            # Simulate trade
            entry=float(df["close"].iloc[i])
            atr=features["atr"]
            if atr<=0: i+=1; continue

            if signal=="BUY":
                sl=entry-atr*1.5; tp1=entry+atr*3; tp2=entry+atr*4.5
            else:
                sl=entry+atr*1.5; tp1=entry-atr*3; tp2=entry-atr*4.5

            # Check next 40 candles for outcome
            outcome="TIMEOUT"; pnl=0; exit_i=min(i+40,len(df)-1)
            for j in range(i+1, min(i+41,len(df))):
                h=float(df["high"].iloc[j]); l=float(df["low"].iloc[j])
                if signal=="BUY":
                    if l<=sl:   outcome="LOSS"; pnl=-(entry-sl); exit_i=j; break
                    if h>=tp1:  outcome="WIN";  pnl=tp1-entry;   exit_i=j; break
                else:
                    if h>=sl:   outcome="LOSS"; pnl=-(sl-entry); exit_i=j; break
                    if l<=tp1:  outcome="WIN";  pnl=entry-tp1;   exit_i=j; break

            if outcome=="TIMEOUT":
                close_price=float(df["close"].iloc[exit_i])
                pnl=(close_price-entry) if signal=="BUY" else (entry-close_price)
                outcome="WIN" if pnl>0 else "LOSS"

            trade={
                "pair":pair_name, "signal":signal, "score":score,
                "entry":entry, "sl":round(sl,5), "tp1":round(tp1,5),
                "outcome":outcome, "pnl":round(pnl/max(entry,1)*100,4),
                "win":1 if outcome=="WIN" else 0,
                **{k:round(float(v),4) if isinstance(v,(int,float)) else v
                   for k,v in features.items() if k!="price"}
            }
            pair_trades.append(trade)
            i+=16  # Skip 4 hours to avoid overlapping trades

        wins=[t for t in pair_trades if t["win"]==1]
        wr=len(wins)/max(len(pair_trades),1)*100
        print(f"  {pair_name}: {len(pair_trades)} trades | Win rate: {wr:.1f}%")
        all_trades.extend(pair_trades)

    if not all_trades:
        print("No trades generated"); return

    df_results=pd.DataFrame(all_trades)
    df_results.to_csv(BACKTEST_FILE,index=False)

    # Summary
    wins=df_results[df_results["win"]==1]
    losses=df_results[df_results["win"]==0]
    wr=len(wins)/len(df_results)*100

    print("\n"+"="*60)
    print("  BACKTEST COMPLETE!")
    print("="*60)
    print(f"  Total trades    : {len(df_results)}")
    print(f"  Wins            : {len(wins)}")
    print(f"  Losses          : {len(losses)}")
    print(f"  Win rate        : {wr:.1f}%")
    print(f"  Avg win (%)     : {wins['pnl'].mean():.3f}%")
    print(f"  Avg loss (%)    : {losses['pnl'].mean():.3f}%")
    print(f"\n  By pair:")
    for pair in df_results["pair"].unique():
        pt=df_results[df_results["pair"]==pair]
        pwr=pt["win"].mean()*100
        print(f"    {pair:<12}: {len(pt):>4} trades | {pwr:.1f}% win rate")
    print(f"\n  By score:")
    for score in sorted(df_results["score"].unique()):
        st=df_results[df_results["score"]==score]
        swr=st["win"].mean()*100
        print(f"    Score {score}/10 : {len(st):>4} trades | {swr:.1f}% win rate")
    print(f"\n  Saved to: {BACKTEST_FILE}")
    print(f"  Run 'python3 bot.py --train' to train ML")
    return df_results

# ════════════════════════════════════════════════════════
#  ML TRAINER
# ════════════════════════════════════════════════════════
def train_ml():
    print("\n"+"="*60)
    print("  ML TRAINER — LEARNING FROM BACKTEST DATA")
    print("="*60)

    if not os.path.exists(BACKTEST_FILE):
        print("  No backtest data found!")
        print("  Run: python3 bot.py --backtest first")
        return

    try:
        from sklearn.ensemble import RandomForestClassifier
        from sklearn.model_selection import train_test_split
        from sklearn.metrics import accuracy_score
        from sklearn.preprocessing import StandardScaler
    except:
        import subprocess
        subprocess.run(["pip3","install","scikit-learn"],check=True)
        from sklearn.ensemble import RandomForestClassifier
        from sklearn.model_selection import train_test_split
        from sklearn.metrics import accuracy_score
        from sklearn.preprocessing import StandardScaler

    df=pd.read_csv(BACKTEST_FILE)
    print(f"  Loaded {len(df)} trades from backtest")

    feature_cols=["rsi","stoch_rsi","adx","atr","macd_hist","macd_cross",
                  "supertrend","pd_pct","ob_bull","ob_bear","fvg_bull","fvg_bear",
                  "rsi_div_bull","rsi_div_bear","ema_bull","ema_bear",
                  "price_vs_ea","score"]

    # Only use columns that exist
    feature_cols=[c for c in feature_cols if c in df.columns]
    X=df[feature_cols].fillna(0)
    y=df["win"]

    X_train,X_test,y_train,y_test=train_test_split(X,y,test_size=0.2,random_state=42)

    scaler=StandardScaler()
    X_train_s=scaler.fit_transform(X_train)
    X_test_s=scaler.transform(X_test)

    model=RandomForestClassifier(
        n_estimators=200, max_depth=10,
        min_samples_leaf=5, random_state=42
    )
    model.fit(X_train_s,y_train)

    y_pred=model.predict(X_test_s)
    acc=accuracy_score(y_test,y_pred)*100

    # Feature importance
    importance=pd.Series(model.feature_importances_,index=feature_cols)
    importance=importance.sort_values(ascending=False)

    # Find optimal threshold per pair
    thresholds={}
    for pair in df["pair"].unique():
        pt=df[df["pair"]==pair]
        best_score=5; best_wr=0
        for s in range(5,11):
            st=pt[pt["score"]>=s]
            if len(st)<10: continue
            wr=st["win"].mean()*100
            if wr>best_wr: best_wr=wr; best_score=s
        thresholds[pair]={"min_score":best_score,"win_rate":round(best_wr,1)}

    # Save model + scaler + thresholds + feature cols
    model_data={
        "model":model, "scaler":scaler,
        "feature_cols":feature_cols,
        "thresholds":thresholds,
        "accuracy":round(acc,1)
    }
    with open(ML_MODEL_FILE,"wb") as f:
        pickle.dump(model_data,f)

    print(f"\n  ML Model trained!")
    print(f"  Accuracy        : {acc:.1f}%")
    print(f"\n  Top indicators  :")
    for feat,imp in importance.head(8).items():
        print(f"    {feat:<20}: {imp*100:.1f}% importance")
    print(f"\n  Optimal scores per pair:")
    for pair,data in thresholds.items():
        print(f"    {pair:<12}: min score {data['min_score']}/10 → {data['win_rate']}% win rate")
    print(f"\n  Saved to: {ML_MODEL_FILE}")
    print(f"  Run 'python3 bot.py --live' to trade with ML brain")

# ════════════════════════════════════════════════════════
#  ML PREDICTOR (used in live trading)
# ════════════════════════════════════════════════════════
def load_ml_model():
    if not os.path.exists(ML_MODEL_FILE): return None
    with open(ML_MODEL_FILE,"rb") as f:
        return pickle.load(f)

def ml_predict(model_data, features, signal, pair, score):
    """ML gives probability of winning"""
    try:
        model=model_data["model"]
        scaler=model_data["scaler"]
        feature_cols=model_data["feature_cols"]
        thresholds=model_data.get("thresholds",{})

        # Check pair threshold
        if pair in thresholds:
            min_score=thresholds[pair]["min_score"]
            if score<min_score:
                return False, 0, f"Score {score} below {pair} minimum {min_score}"

        row=[features.get(c,0) for c in feature_cols]
        row_s=scaler.transform([row])
        prob=model.predict_proba(row_s)[0][1]*100

        approved=prob>=60  # ML must give 60%+ win probability
        return approved, round(prob,1), f"ML win probability: {prob:.1f}%"
    except Exception as e:
        return True, 50, f"ML error: {e}"

# ════════════════════════════════════════════════════════
#  ENTRY POINT
# ════════════════════════════════════════════════════════
if __name__=="__main__":
    if "--backtest" in sys.argv:
        run_backtest()
    elif "--train" in sys.argv:
        train_ml()
    else:
        print("Usage:")
        print("  python3 backtester.py --backtest")
        print("  python3 backtester.py --train")