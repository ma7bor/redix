#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
static int port, val_len, pipe_n, clients, total;
static char *val;
static char cmd_get[128]; static int cmd_get_len;
static volatile long long done, errors;
static void *worker(void *arg){
 int id=(int)(intptr_t)arg;
 int fd=socket(AF_INET,SOCK_STREAM,0); int one=1; setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&one,sizeof(one));
 struct sockaddr_in a={0}; a.sin_family=AF_INET; a.sin_port=htons(port); a.sin_addr.s_addr=htonl(INADDR_LOOPBACK);
 if(connect(fd,(struct sockaddr*)&a,sizeof(a))){errors++;return 0;}
 int my=(total/clients)+(id==0?(total%clients):0);
 char *sbuf=malloc((size_t)pipe_n*cmd_get_len); int sbuf_len=0;
 for(int i=0;i<pipe_n;i++){ memcpy(sbuf+sbuf_len,cmd_get,cmd_get_len); sbuf_len+=cmd_get_len; }
 size_t rcap=(size_t)val_len*pipe_n + 4096 + (size_t)pipe_n*32;
 char *rbuf=malloc(rcap);
 int sent=0; long long received=0; int in_flight=0;
 while(received<my && !errors){
  while(in_flight==0 && sent<my){
   int batch=pipe_n; if(batch>my-sent)batch=my-sent;
   size_t blen=(size_t)batch*cmd_get_len; size_t off=0;
   while(off<blen){ ssize_t n=send(fd,sbuf+off,blen-off,0); if(n<=0){errors++;break;} off+=n; }
   sent+=batch; in_flight=batch;
  }
  if(errors)break;
  /* read all replies for batch */
  size_t rlen=0; int got=0;
  while(got<in_flight){
   ssize_t n=recv(fd,rbuf+rlen,rcap-rlen,0); if(n<=0){errors++;break;} rlen+=n;
   /* parse as many as possible */
   size_t p=0;
   while(got<in_flight && p<rlen){
    if(rbuf[p]!='$'){errors++;break;}
    size_t q=p+1; while(q<rlen && rbuf[q]!='\r')q++; if(q+2>rlen)break;
    long len=strtol(rbuf+p+1,0,10);
    if(len<0){errors++;break;}
    if(q+2+(size_t)len+2>rlen)break;
    if(len!=val_len || rbuf[q+2+len]!='\r' || rbuf[q+2+len+1]!='\n'){errors++;break;}
    /* validate sparse bytes */
    if(rbuf[q+2]!=val[0] || rbuf[q+2+len-1]!=val[len-1]){errors++;break;}
    got++; p=q+2+len+2;
   }
   if(p>0 && p<rlen) memmove(rbuf,rbuf+p,rlen-p);
   rlen-=p;
  }
  if(errors)break;
  received+=in_flight; in_flight=0;
 }
 __sync_fetch_and_add(&done,received);
 close(fd); free(sbuf); free(rbuf); return 0;
}
int main(int argc,char**argv){
 (void)argc;
 port=atoi(argv[1]); val_len=atoi(argv[2]); pipe_n=atoi(argv[3]); clients=atoi(argv[4]); total=atoi(argv[5]);
 val=malloc((size_t)val_len); for(int i=0;i<val_len;i++) val[i]=(char)(i*7);
 int l=snprintf(cmd_get,sizeof(cmd_get),"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n"); cmd_get_len=l;
 pthread_t *ts=calloc(clients,sizeof(pthread_t));
 struct timespec t0,t1; clock_gettime(CLOCK_MONOTONIC,&t0);
 for(int i=0;i<clients;i++) pthread_create(&ts[i],0,worker,(void*)(intptr_t)i);
 for(int i=0;i<clients;i++) pthread_join(ts[i],0);
 clock_gettime(CLOCK_MONOTONIC,&t1);
 double el=(t1.tv_sec-t0.tv_sec)+(t1.tv_nsec-t0.tv_nsec)/1e9;
 double bytes=(double)done*(double)val_len;
 printf("ops=%lld errs=%lld elapsed=%.4f reqps=%.1f GBps=%.3f\n",done,errors,el,done/el,bytes/el/1e9);
}
