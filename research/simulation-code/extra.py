import subprocess,numpy as np,json
def go(a): return np.array(subprocess.run(['./des']+[str(x) for x in a],capture_output=True,text=True,check=True).stdout.split(),float).reshape(-1,3)
def ser(p,q,lam=700): return np.array([go([s,lam,*p,q,0,300,60,70,.3,0,0]) for s in range(1,31)])
for n,p,q in(('jitter+bounded',(3,.1,1,0,0,0),100),('jit+budget+bounded',(3,.1,1,1,0,0),100),('none+bounded',(0,.1,0,0,0,0),100)):
    r=ser(p,q);F,G,A=r[...,0],r[...,1],r[...,2]
    k=[next((i-70 for i in range(70,290) if G[s,i:i+10].sum()>=.95*F[s,i:i+10].sum()),None) for s in range(30)]
    l=(F[:,60:300]-G[:,60:300]).sum(1)
    print(n,'late',(G[:,240:].sum(1)/F[:,240:].sum(1)).mean(),'loss',l.mean().round(),(2.045*l.std(ddof=1)/30**.5).round(),'amp',(A[:,60:120].sum(1)/F[:,60:120].sum(1)).mean().round(2),'rec',sum(x is not None for x in k),np.mean([x for x in k if x is not None]).round(1))
d=json.load(open('des.json'))['e3']
rows=[]
for j in range(0,80,2):
    rows.append('{t:%d,a:%d,b:%d,c:%d}'%(50+j-60,*[round((d[k]['ts'][j]+d[k]['ts'][j+1])/2) for k in('none','exp+jitter','jit+budget')]))
print(','.join(rows))
