import numpy as np
rng=np.random.default_rng(1);K=1_000_000;PEAK=50000;CAP=2000
print('keys skew P W salt | mean-max util, p95 max util, frac runs overloaded, mean lag growth ev/s, top key eps')
for sk in (0,.6,.8,1.0):
    w=1/np.arange(1,K+1)**sk;w/=w.sum()
    for P,W,salt in ((64,25,0),(64,32,0),(64,40,0),(64,64,0),(256,32,0),(256,40,0),(256,40,1),(64,64,1)):
        mx=[];lag=[]
        for _ in range(200):
            if salt:
                hot=w*PEAK>200; b=np.repeat(w[hot]/8,8); ww=np.concatenate([b,w[~hot]])
            else: ww=w
            pl=np.bincount(rng.integers(0,P,len(ww)),ww,P)*PEAK
            wl=np.bincount(np.arange(P)%W,pl,W); mx.append(wl.max()/CAP);lag.append(np.maximum(wl-CAP,0).sum())
        mx=np.array(mx);print(sk,P,W,salt,'|',mx.mean().round(3),np.quantile(mx,.95).round(3),(mx>1).mean(),round(np.mean(lag)),round(w[0]*PEAK))
