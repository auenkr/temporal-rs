import re,sys,glob,collections
tot=collections.Counter(); win=collections.Counter(); runs=set()
for f in sorted(glob.glob(sys.argv[1]+'/*/reapply.trace')):
    races=[];cur=[];v=0;st=0;dup=[]
    for l in open(f):
        m=re.match(r'Nexus contender state=(\w+) HTTP=(\d+) err=<nil>',l)
        if m:
            cur.append(m.groups())
            if len(cur)==4: races.append(cur);cur=[]
        m=re.match(r'Nexus concurrent verified peers=(\w+) target=(\w+) duplicate=(\w+) phase=(\w+)',l)
        if m:
            r=races[-1]; assert r[3][0]==m[3] and len(races)==v+1; v+=1; dup.append(m.groups())
        m=re.match(r'Nexus stale retry removed owner=(\S+) run=(\S+) task=(\S+)',l)
        if m: st+=1; runs.add(m[2])
    assert not cur and len(races)==v==st==12 and len(set(dup))==12
    for r in races:
        ok=[s for s,c in r if c=='200']; assert len(ok)==1 and sum(c=='404' for _,c in r)==3
        win[ok[0]]+=1; tot['races']+=1; tot['404']+=3
    print(f.split('/')[-2],'12 races ok')
print(dict(tot),dict(win),'distinct stale runs',len(runs))
