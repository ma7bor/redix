"""Exercise only child processes on ephemeral ports, never the user's Redis."""
import os, socket, subprocess as sp, time, tempfile, contextlib
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

if not __debug__:raise RuntimeError("Tests require Python assertions")
binary=Path(os.environ.get("RR_BIN","target/debug/rr-node")).resolve()
def encode(*args):
    items=[x if isinstance(x,bytes) else str(x).encode() for x in args]
    return b'*%d\r\n'%len(items)+b''.join(b'$%d\r\n'%len(x)+x+b'\r\n' for x in items)
def reply(f):
    h=f.readline()
    assert h.endswith(b'\r\n'),h
    p,v=h[:1],h[1:-2]
    if p==b'$':
        if v==b'-1':return None
        data=f.read(int(v))
        assert f.read(2)==b'\r\n'
        return data
    if p in [b'*',b'~',b'%']:
        if v==b'-1':return None
        return [reply(f) for _ in range(int(v)*(2 if p==b'%' else 1))]
    if p==b':':return int(v)
    if p==b'_':return None
    return h[:-2]
class Client:
    def __init__(self,port):
        if isinstance(port,int):self.s=socket.create_connection(('127.0.0.1',port),timeout=8)
        else:
            self.s=socket.socket(socket.AF_UNIX);self.s.settimeout(8);self.s.connect(str(port))
        self.s.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1) if isinstance(port,int) else None
        self.f=self.s.makefile('rb')
    def __call__(self,*args):
        self.s.sendall(encode(*args));return reply(self.f)
    def close(self):
        self.f.close();self.s.close()
@contextlib.contextmanager
def running(*args):
    p=sp.Popen([binary,'--port','0',*args],stdout=sp.PIPE)
    try:
        line=p.stdout.readline().decode()
        assert line.startswith('ready '),line
        yield int(line.split()[1].split(':')[1])
    finally:
        p.kill();p.wait()
def stress(port):
    a,b=Client(port),Client(port)
    assert a('WATCH','gone')==b'+OK'
    assert b('SET','gone',1)==b'+OK' and b('DEL','gone')==1
    assert a('MULTI')==b'+OK' and a('SET','missing',1)==b'+QUEUED' and a('EXEC') is None
    assert a('GET','missing') is None
    a('SET','short','k','PX',100);a('WATCH','short');time.sleep(.13);a('MULTI');a('PING');assert a('EXEC') is None
    a('MULTI');assert a('GET').startswith(b'-ERR');assert a('EXEC').startswith(b'-EXECABORT')
    assert a('EVAL',"redis.call('set',KEYS[1],ARGV[1]); return redis.call('incr',KEYS[1])",1,'num',4)==5
    assert a('EVAL','return os.execute("true")',0).startswith(b'-ERR')
    assert a('EVAL','while true do end',0).startswith(b'-ERR')
    assert a('PING')==b'+PONG'
    a.s.sendall(encode('SET',b'\0',b'\r\n\0')+encode('GET',b'\0'))
    assert reply(a.f)==b'+OK' and reply(a.f)==b'\r\n\0'
    assert b('HELLO',3)[5]==3 and b('GET','gone') is None
    assert int(b('TIME')[0])>0 and b('CLIENT','ID')>0
    assert b('ZADD','r3',1,'x')==1 and b('ZRANGE','r3',0,-1,'WITHSCORES')==[[b'x',b',1']]
    broken=Client(port)
    broken.s.sendall(b'*1\r\n$-5\r\n')
    assert reply(broken.f).startswith(b'-ERR') and not broken.f.read(1)
    broken.close()
    keys=['atomic'+str(i) for i in range(8)]
    def worker(i):
        c=Client(port)
        for j in range(80):
            if i%2:
                assert c('MULTI')==b'+OK'
                for k in (keys if i==1 else keys[::-1]):assert c('SET',k,i*100+j)==b'+QUEUED'
                assert c('EXEC')==[b'+OK']*len(keys)
            else:
                values=c('MGET',*keys)
                assert len(set(values))==1,values
            assert isinstance(c('INCR','counter'),int)
        c.close()
    with ThreadPoolExecutor(6) as pool:list(pool.map(worker,range(6)))
    assert a('GET','counter')==b'480'
    a.close();b.close()
    print('PASS pipelining, Lua, WATCH, RESP3, 240 EXEC / 240 coherent reads, 480 increments')
def memory(port):
    c=Client(port)
    c('FLUSHALL')
    v=b'x'*100
    assert c('CONFIG','GET','maxmemory')==[b'maxmemory',b'0']
    assert c('SET','m',v)==b'+OK'
    info=c('INFO','memory').decode()
    used=int([x for x in info.splitlines() if x.startswith('used_memory:')][0].split(':')[1])
    assert used==c('MEMORY','USAGE','m')==len(v)+1+64,(used,info)
    assert c('CONFIG','SET','maxmemory','bogus').startswith(b'-ERR')
    assert c('CONFIG','SET','maxmemory-policy','bogus').startswith(b'-ERR')
    assert c('CONFIG','SET','maxmemory','500')==b'+OK'
    assert c('CONFIG','GET','maxmemory')==[b'maxmemory',b'500']
    assert c('CONFIG','SET','maxmemory-policy','allkeys-lru')==b'+OK'
    assert c('FLUSHALL')==b'+OK'
    assert c('SET','a',v)==b'+OK' and c('SET','b',v)==b'+OK' and c('SET','c',v)==b'+OK'
    assert c('GET','a')==v
    assert c('SET','d',v)==b'+OK' and c('PING')==b'+PONG'
    assert c('MGET','a','b','c','d')==[v,None,v,v]
    info=c('INFO','memory').decode()
    assert 'maxmemory:500' in info and 'maxmemory_policy:allkeys-lru' in info,info
    assert c('MULTI')==b'+OK'
    assert c('SET','e',v)==b'+QUEUED' and c('SET','f',v)==b'+QUEUED'
    assert c('EXEC')==[b'+OK',b'+OK']
    info=c('INFO','memory').decode()
    used=int([x for x in info.splitlines() if x.startswith('used_memory:')][0].split(':')[1])
    assert used<=500 and 'maxmemory:500' in info,info
    assert c('DBSIZE')==3
    assert c('CONFIG','SET','maxmemory-policy','noeviction')==b'+OK'
    assert c('CONFIG','SET','maxmemory','400')==b'+OK'
    assert c('SET','oom',v).startswith(b'-OOM command not allowed when used memory >')
    assert c('EVAL',"return redis.call('set',KEYS[1],ARGV[1])",1,'oomlua',v).startswith(b'-OOM command not allowed when used memory >')
    before=c('DBSIZE')
    assert c('MULTI')==b'+OK'
    assert c('SET','oomq',v).startswith(b'-OOM command not allowed when used memory >')
    assert c('DEL','a')==b'+QUEUED'
    assert c('EXEC').startswith(b'-EXECABORT')
    assert c('DBSIZE')==before
    assert c('EVAL','return redis.call("get",KEYS[1])',1,'a') in (None,v)
    assert c('CONFIG','SET','maxmemory','0')==b'+OK'
    assert c('CONFIG','GET','maxmemory-policy')==[b'maxmemory-policy',b'noeviction']
    c('FLUSHALL')
    c.close()
    print('PASS CONFIG/INFO maxmemory, LRU eviction, MULTI eviction, MEMORY USAGE')
def compare(port,folder):
    path=folder/'redis.sock'
    p=sp.Popen([os.environ['RR_REFERENCE'],'--port','0','--unixsocket',str(path),'--save','','--appendonly','no','--dir',str(folder)],stdout=sp.DEVNULL)
    try:
        for _ in range(200):
            if path.exists():break
            time.sleep(.02)
        a,b=Client(port),Client(path)
        vector="""PING;ECHO xyz;FLUSHDB;GET x;SET x 12;INCR x;SET x 2 NX;SET x 2 XX GET;GETDEL x;EXISTS x;MSET a 11 b 22;MGET b a c;MSETNX a 99 c 100;RENAME b new;GET new;DEL a a new;SETNX k 2;INCRBY k 7;DECR k;DECRBY k 2;APPEND k 45;STRLEN k;GETRANGE k -2 -1;GETSET k 1;PERSIST k;EXPIRE k 70;PERSIST k;TTL k;PTTL absent;HSET h f 12;HINCRBY h f 10;HGET h f;HMGET h f g;TYPE h;GET h;LPUSH l 1 2;RPUSH l 3;LRANGE l 0 -1;LPOP l 2;LLEN l;SADD s a b a;SREM s a;SISMEMBER s b;SCARD s;ZADD z 2 b 1 a;ZRANGE z 0 -1 WITHSCORES;ZREM z a;MULTI;SET tx 1;INCR h;GET tx;EXEC;SELECT 2;DBSIZE;SELECT 0;GET tx;SETBIT bit 9 1;GETBIT bit 9;BITCOUNT bit;BITCOUNT bit 1 9 BIT;SETRANGE bit 2 data;GET bit;GETEX bit PX 5000;GETEX bit PERSIST;MULTI;SELECT 3;SET inside 1;UNWATCH;EXEC;GET inside;SELECT 0;GET inside;FLUSHALL;SETEX t 300 aaa;PEXPIRE t 90000;EXPIREAT t 2000000000;EXPIRETIME t;PEXPIREAT t 2000000000001;PEXPIRETIME t;SUBSTR t 1 -1;PSETEX p 60000 hello;TOUCH t p;RENAMENX t p;UNLINK p;HSETNX hash a 3;HSTRLEN hash a;HKEYS hash;HVALS hash;HGETALL hash;HEXISTS hash a;HLEN hash;HMSET hash b v;HDEL hash a;RPUSHX list a;LPUSH list a;LPUSHX list b;RPUSHX list c;LSET list -1 abc;LINDEX list -1;LTRIM list 0 1;RPOP list;SADD set m;SMEMBERS set;ZADD sorted 1 m;ZSCORE sorted m;ZCARD sorted;ZREVRANGE sorted 0 -1;WATCH t;MULTI;INCR t;DISCARD;EVAL return(42) 0;FLUSHALL;QUIT"""
        for item in vector.split(';'):
            x,y=a(*item.split()),b(*item.split())
            assert x==y,(item,x,y)
        a.close();b.close()
        print('PASS',len(vector.split(';')),'differential responses vs Redis')
    finally:
        p.terminate();p.wait(timeout=8)
if __name__=='__main__':
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);file=root/'data.rrj'
        with running('--shards','4') as port:
            if os.environ.get('RR_REFERENCE'):compare(port,root)
            stress(port)
            memory(port)
        with running('--journal',file,'--shards','4') as port:
            a=Client(port)
            a('MULTI');a('MSET','a','1','b','2');a('HSET','h','k','v');assert a('EXEC')==[b'+OK',1]
            assert a('SET','ttl',1,'PX',50)==b'+OK'
            a.close()
        time.sleep(.08)
        with running('--journal',file,'--shards','2') as port:
            a=Client(port);assert a('MGET','a','b','ttl')==[b'1',b'2',None] and a('HGET','h','k')==b'v';a.close()
        data=bytearray(file.read_bytes());data[-1]^=1;file.write_bytes(data)
        result=sp.run([binary,'--port','0','--journal',file],capture_output=True,timeout=5)
        assert result.returncode and b'invalid or incomplete journal record' in result.stderr,result
        print('PASS kill/restart, shard-count change, expiry, checksum rejection')
        evfile=root/'evict.rrj'
        v=b'y'*100
        with running('--journal',evfile,'--shards','4') as port:
            c=Client(port)
            assert c('CONFIG','SET','maxmemory','500')==b'+OK'
            assert c('CONFIG','SET','maxmemory-policy','allkeys-lru')==b'+OK'
            assert c('SET','a',v)==b'+OK' and c('SET','b',v)==b'+OK' and c('SET','c',v)==b'+OK'
            assert c('GET','a')==v
            assert c('SET','d',v)==b'+OK' and c('PING')==b'+PONG'
            assert c('MGET','a','b','c','d')==[v,None,v,v]
            c.close()
        time.sleep(.05)
        with running('--journal',evfile,'--shards','2') as port:
            c=Client(port)
            assert c('MGET','a','b','c','d')==[v,None,v,v]
            c.close()
        print('PASS journaled eviction survives restart and shard-count change')
        aoffile=root/'evict.aof'
        with running('--aof',aoffile,'--shards','4') as port:
            c=Client(port)
            assert c('CONFIG','SET','maxmemory','500')==b'+OK'
            assert c('CONFIG','SET','maxmemory-policy','allkeys-lru')==b'+OK'
            assert c('SET','a',v)==b'+OK' and c('SET','b',v)==b'+OK' and c('SET','c',v)==b'+OK'
            assert c('GET','a')==v
            assert c('SET','d',v)==b'+OK' and c('PING')==b'+PONG'
            assert c('MGET','a','b','c','d')==[v,None,v,v]
            c.close()
        time.sleep(.05)
        with running('--aof',aoffile,'--shards','2') as port:
            c=Client(port)
            assert c('MGET','a','b','c','d')==[v,None,v,v]
            c.close()
        print('PASS AOF eviction survives restart and shard-count change')
        with running('--shards','4') as source:
            c=Client(source)
            assert c('CONFIG','SET','maxmemory','500')==b'+OK'
            assert c('CONFIG','SET','maxmemory-policy','allkeys-lru')==b'+OK'
            assert c('SET','a',v)==b'+OK' and c('SET','b',v)==b'+OK' and c('SET','c',v)==b'+OK'
            assert c('GET','a')==v
            assert c('SET','d',v)==b'+OK' and c('PING')==b'+PONG'
            assert c('MGET','a','b','c','d')==[v,None,v,v]
            with running('--replica-of',str(source),'--shards','2') as replica:
                r=Client(replica)
                assert r('MGET','a','b','c','d')==[v,None,v,v]
                assert c('SET','e',v)==b'+OK' and c('PING')==b'+PONG'
                for _ in range(200):
                    if r('MGET','b','c','d','e')==[None,v,v,v]:break
                    time.sleep(.02)
                assert r('MGET','a','b','c','d','e')==[None,None,v,v,v]
                r.close()
            c.close()
        print('PASS replication of evicted deletions, atomic snapshot and live updates')
