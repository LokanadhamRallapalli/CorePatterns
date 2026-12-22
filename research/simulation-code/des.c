// DES of one service: c FIFO workers, exponential service, clients w/ timeouts, retries, budget, breaker, shedding.
#include <stdio.h>
#include <stdlib.h>
#include <math.h>
#include <string.h>
#include <stdint.h>
static uint64_t s[2];
static inline uint64_t nx(){uint64_t a=s[0],b=s[1];s[0]=b;a^=a<<23;s[1]=a^b^(a>>17)^(b>>26);return s[1]+b;}
static inline double U(){return ((nx()>>11)+0.5)/9007199254740992.0;}
static inline double ex(double m){return -m*log(U());}
#define C 10
#define SVC 0.010
#define TO 0.5
typedef struct{double t;int k;long a;}Ev; // k:0 arrival 1 done 2 timeout 3 retry
static Ev*h;static long hn,hc;
static void push(double t,int k,long a){if(hn==hc){hc=hc?hc*2:1<<16;h=realloc(h,hc*sizeof(Ev));}long i=hn++;while(i&&h[(i-1)/2].t>t){h[i]=h[(i-1)/2];i=(i-1)/2;}h[i]=(Ev){t,k,a};}
static Ev pop(){Ev r=h[0],l=h[--hn];long i=0;for(;;){long c=2*i+1;if(c>=hn)break;if(c+1<hn&&h[c+1].t<h[c].t)c++;if(h[c].t>=l.t)break;h[i]=h[c];i=c;}h[i]=l;return r;}
typedef struct{double sent,dl;long req;int st;}At; // st 0 waiting 1 resolved
typedef struct{double t0;int n;char crit,cl,done;}Rq;
static At*A;static long an,ac;static Rq*R;static long rn,rc;static long*Q;static long qh,qt,qc;
#define NC 20
#define BW 30
typedef struct{int ok[BW],bad[BW];long sec[BW];int state;double until;int probe;}Br;
static Br br[NC];static double tok[NC];
static int retry,budget,breaker,dropexp,qlim,prio;static double base;static int jitter;static double T,trig0,trig1,trigf,lam;
static double now;static int busy;static long attempts;static int G[4000],F[4000],AT[4000],CG[2],CF[2],BG,BF;static double*lat;static long ln;static double warm;
static void start(long a){double m=SVC;if(now>=trig0&&now<trig1)m/=trigf;busy++;push(now+ex(m),1,a);}
static void next(){while(qh<qt&&busy<C){long a=Q[qh++];if(dropexp&&now>A[a].dl)continue;start(a);}}
static void brrec(int c,int ok){if(!breaker)return;Br*b=&br[c];long sec=(long)now;int i=sec%BW;if(b->sec[i]!=sec){b->sec[i]=sec;b->ok[i]=b->bad[i]=0;}if(ok)b->ok[i]++;else b->bad[i]++;
 if(b->state==2){if(ok){b->state=0;for(int j=0;j<BW;j++)b->ok[j]=b->bad[j]=0;}else{b->state=1;b->until=now+15;}b->probe=0;return;}
 if(b->state==0){int o=0,d=0;for(int j=0;j<BW;j++)if(sec-b->sec[j]<BW){o+=b->ok[j];d+=b->bad[j];}if(o+d>=20&&d>=0.5*(o+d)){b->state=1;b->until=now+15;}}}
static int brallow(int c){if(!breaker)return 1;Br*b=&br[c];if(b->state==1){if(now>=b->until){b->state=2;b->probe=0;}else return 0;}if(b->state==2){if(b->probe)return 0;b->probe=1;}return 1;}
static void failq(long r);
static void send(long r){Rq*q=&R[r];if(!brallow(q->cl)){failq(r);return;}
 attempts++;AT[(int)now]++;
 if(an==ac){ac=ac?ac*2:1<<16;A=realloc(A,ac*sizeof(At));}
 long a=an++;double dl=now+TO;if(retry&&dl>q->t0+2.0)dl=q->t0+2.0;A[a]=(At){now,dl,r,0};
 long ql=qt-qh;int lim=qlim;if(prio&&!q->crit)lim=qlim/2;
 if(qlim&&ql>=lim){A[a].st=1;brrec(q->cl,0);failq(r);return;}
 push(dl,2,a);
 if(busy<C&&qh==qt)start(a);else{if(qt==qc){if(qh>qc/2){memmove(Q,Q+qh,(qt-qh)*sizeof(long));qt-=qh;qh=0;}else{qc=qc?qc*2:1<<16;Q=realloc(Q,qc*sizeof(long));}}Q[qt++]=a;}}
static void failq(long r){Rq*q=&R[r];if(q->n>=retry)return;
 if(budget){if(tok[q->cl]<1)return;tok[q->cl]-=1;}
 double d=base*(1<<q->n);if(jitter)d*=U();q->n++;
 if(now+d-q->t0>=2.0)return;push(now+d,3,r);}
int main(int c,char**v){ // seed lam retry base jitter budget breaker dropexp qlim prio T trig0 trig1 trigf warm mode
 s[0]=atol(v[1])*0x9E3779B97F4A7C15ULL+1;s[1]=0xD1B54A32D192ED03ULL^atol(v[1]);for(int i=0;i<50;i++)nx();
 lam=atof(v[2]);retry=atoi(v[3]);base=atof(v[4]);jitter=atoi(v[5]);budget=atoi(v[6]);breaker=atoi(v[7]);dropexp=atoi(v[8]);qlim=atoi(v[9]);prio=atoi(v[10]);T=atof(v[11]);trig0=atof(v[12]);trig1=atof(v[13]);trigf=atof(v[14]);warm=atof(v[15]);int mode=atoi(v[16]);
 for(int i=0;i<NC;i++){tok[i]=10;for(int j=0;j<BW;j++)br[i].sec[j]=-1000;}
 rc=(long)(lam*T*1.2)+1000;R=calloc(rc,sizeof(Rq));lat=malloc(rc*sizeof(double));push(ex(1/lam),0,0);
 while(hn){Ev e=pop();now=e.t;if(now>=T)break;
  if(e.k==0){push(now+ex(1/lam),0,0);if(rn==rc)break;long r=rn++;R[r]=(Rq){now,0,U()<0.2,(char)(nx()%NC),0};int cl=R[r].cl;if(budget){tok[cl]+=0.1;if(tok[cl]>10)tok[cl]=10;}F[(int)now]++;if(now>=warm&&now<T-3)CF[(int)R[r].crit]++;send(r);}
  else if(e.k==1){busy--;At*a=&A[e.a];if(!a->st){a->st=1;Rq*q=&R[a->req];brrec(q->cl,1);if(!q->done){q->done=1;G[(int)now]++;if(q->t0>=warm&&q->t0<T-3){CG[(int)q->crit]++;lat[ln++]=now-q->t0;}}}next();}
  else if(e.k==2){At*a=&A[e.a];if(!a->st){a->st=1;brrec(R[a->req].cl,0);failq(a->req);}}
  else send(e.a);}
 if(mode==0){for(int i=0;i<(int)T;i++)printf("%d %d %d\n",F[i],G[i],AT[i]);}
 else{int cmp(const void*a,const void*b){double x=*(double*)a,y=*(double*)b;return (x>y)-(x<y);}qsort(lat,ln,sizeof(double),cmp);
  printf("%d %d %d %d %g\n",CF[0],CG[0],CF[1],CG[1],ln?lat[(long)(ln*.99)]:0.0);}
}
