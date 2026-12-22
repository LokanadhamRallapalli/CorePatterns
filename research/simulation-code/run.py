import subprocess,numpy as np,json
from concurrent.futures import ThreadPoolExecutor
from scipy import stats
S=30
def go(a): return np.array(subprocess.run(['./des']+[str(x) for x in a],capture_output=True,text=True,check=True).stdout.split(),float)
def ci(x): x=np.asarray(x,float);return round(x.mean(),4),round(stats.t.ppf(.975,len(x)-1)*x.std(ddof=1)/len(x)**.5,4)
ex=ThreadPoolExecutor(2);out={}
P={'none':(0,.1,0,0,0,0),'fixed':(3,0,0,0,0,0),'exp':(3,.1,0,0,0,0),'exp+jitter':(3,.1,1,0,0,0),'jit+breaker':(3,.1,1,0,1,0),'jit+drop':(3,.1,1,0,0,1),'jit+budget':(3,.1,1,1,0,0),'jit+budget+breaker':(3,.1,1,1,1,0)}
def e3(p,lam):
    r=list(ex.map(lambda s:go([s,lam,*p,0,0,300,60,70,.3,0,0]).reshape(-1,3),range(1,S+1)))
    g=np.array(r);F,G,A=g[...,0],g[...,1],g[...,2]
    rec=[]
    for f,gg in zip(F,G):
        k=np.convolve(gg,np.ones(10),'valid')/np.convolve(f,np.ones(10),'valid')
        t=[i for i in range(70,290) if k[i]>=.95]; rec.append(t[0]-70 if t else np.nan)
    late=G[:,240:300].sum(1)/F[:,240:300].sum(1)
    return dict(late=ci(late),pre=ci(G[:,20:60].sum(1)/F[:,20:60].sum(1)),loss=ci((F[:,60:300]-G[:,60:300]).sum(1)),amp=ci(A[:,60:120].sum(1)/F[:,60:120].sum(1)),amplate=ci(A[:,240:300].sum(1)/F[:,240:300].sum(1)),recovered=int(np.isfinite(rec).sum()),rec=round(float(np.nanmean(rec)),1) if np.isfinite(rec).any() else None,recmax=float(np.nanmax(rec)) if np.isfinite(rec).any() else None,ts=[round(x) for x in G.mean(0)[50:150]])
out['e3']={k:e3(p,700) for k,p in P.items()}
for k,v in out['e3'].items(): print(k,{a:b for a,b in v.items() if a!='ts'})
print('sweep')
for lam in (200,250,300,350,400,500,600,700,800,850):
    row={}
    for k in('none','exp+jitter','jit+budget'):
        d=e3(P[k],lam);row[k]=(d['late'][0],d['recovered'])
    out.setdefault('sweep',{})[lam]=row;print(lam,row)
print('overload')
O={'unbounded':(0,0,0),'expired-drop':(1,0,0),'bounded':(0,100,0),'bounded+prio':(0,100,1)}
for x in (.6,.8,.9,1.0,1.1,1.25,1.5,2.0):
    for k,(d,q,p) in O.items():
        r=np.array(list(ex.map(lambda s:go([s,1000*x,0,.1,0,0,0,d,q,p,120,1e9,1e9,1,20,1]),range(1,S+1))))
        good=(r[:,1]+r[:,3])/97; z=dict(good=ci(good),crit=ci(r[:,3]/r[:,2]),be=ci(r[:,1]/r[:,0]),p99=ci(r[:,4]*1000))
        out.setdefault('e4',{}).setdefault(k,{})[x]=z;print(x,k,z)
json.dump(out,open('des.json','w'))
