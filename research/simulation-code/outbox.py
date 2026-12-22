import sqlite3,random,json,heapq,statistics as st
class Crash(Exception):pass
N=20000;p=.01
def run(seed,mode):
    r=random.Random(seed)
    def cr():
        if r.random()<p: raise Crash
    a=sqlite3.connect(':memory:',isolation_level=None);b=sqlite3.connect(':memory:',isolation_level=None)
    a.execute('create table orders(id integer primary key)');a.execute('create table outbox(id integer primary key,sent int)')
    b.execute('create table inbox(id integer primary key)');b.execute('create table effect(id int)')
    log=[];off=0
    def tx(c,f):
        c.execute('begin')
        try: f();cr();c.execute('commit')
        except BaseException: c.execute('rollback');raise
    outb=mode.startswith('outbox')
    for i in range(N):
        try:
            cr()
            if outb: tx(a,lambda:(a.execute('insert into orders values(?)',(i,)),cr(),a.execute('insert into outbox values(?,0)',(i,))))
            elif mode.startswith('db-first'):
                tx(a,lambda:a.execute('insert into orders values(?)',(i,)));cr();log.append(i)
            else:
                log.append(i);cr();tx(a,lambda:a.execute('insert into orders values(?)',(i,)))
        except Crash: pass
        if outb and i%50==49 or i==N-1 and outb:
            while True:
                try:
                    rows=a.execute('select id from outbox where sent=0 order by id limit 50').fetchall()
                    if not rows: break
                    def rel():
                        for (x,) in rows: log.append(x);a.execute('update outbox set sent=1 where id=?',(x,))
                    # one crash opportunity per batch between publish and commit
                    tx(a,rel)
                except Crash: pass
    while off<len(log):
        x=log[off]
        try:
            cr()
            def h():
                if mode.endswith('inbox'):
                    if b.execute('insert or ignore into inbox values(?)',(x,)).rowcount==0: return
                b.execute('insert into effect values(?)',(x,))
            tx(b,h);cr();off+=1
        except Crash: pass
    O={x for x, in a.execute('select id from orders')};E=[x for x, in b.execute('select id from effect')];ES=set(E)
    return len(O-ES)/len(O)*1e4,len(ES-O)/len(O)*1e4,(len(E)-len(ES))/len(O)*1e4,len(log)-len(set(log))
for m in('db-first+plain','publish-first+plain','outbox+plain','outbox+inbox'):
    R=[run(s,m) for s in range(30)]
    print(m,'lost/phantom/dup per 10k orders, dup publishes',[(round(st.mean(c),1),round(2.045*st.stdev(c)/30**.5,1)) for c in zip(*R)],flush=True)
# relay ordering
def relay(seed,n,keyed,util=.7,batch=500,lat=.002,dur=60):
    r=random.Random(seed);rate=util*n/lat;ev=[];t=0;gap=.2
    k=0
    while t<dur:
        t+=r.expovariate(rate/5);u=t
        for q in range(5): ev.append((u,k,q));u+=r.expovariate(1/gap)
        k+=1
    ev.sort();pend=[[] for _ in range(n)] if keyed else [[]];i=0
    import collections
    pend=[collections.deque() for _ in range(n if keyed else 1)]
    h=[(0,w) for w in range(n)];pub=[]
    while h:
        now,w=heapq.heappop(h)
        while i<len(ev) and ev[i][0]<=now: pend[ev[i][1]%n if keyed else 0].append(ev[i]);i+=1
        q=pend[w if keyed else 0];b=[q.popleft() for _ in range(min(batch,len(q)))]
        if not b:
            if i<len(ev): heapq.heappush(h,(now+.2,w))
            continue
        for e in b: now+=r.expovariate(1/lat);pub.append((now,e[1],e[2]))
        heapq.heappush(h,(now,w))
    pub.sort();mx={};bad=0
    for _,k,q in pub:
        if q<mx.get(k,-1): bad+=1
        mx[k]=max(q,mx.get(k,-1))
    keys=len(mx)
    return bad/len(pub)*100
for n in(1,2,4,8):
    for kd in(0,1):
        R=[relay(s,n,kd) for s in range(30)];print('relays',n,'keyed',kd,'% events out of order',round(st.mean(R),2),round(2.045*st.stdev(R)/30**.5,2),flush=True)
