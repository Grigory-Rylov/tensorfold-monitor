import urllib.request, json, re, time, threading
W=458752
def scrape():
    t=urllib.request.urlopen('http://192.168.1.213:8888/metrics',timeout=5).read().decode()
    d={}
    for line in t.splitlines():
        m=re.match(r'tensorfold:kv_cache_usage_ratio\{pool="(\d)"\} ([0-9.e+-]+)',line)
        if m: d['pool'+m.group(1)]=float(m.group(2))
        m=re.match(r'tensorfold:(generation_tokens_total|generation_tokens_running|decode_rounds_total) ([0-9.e+-]+)',line)
        if m: d[m.group(1)]=float(m.group(2))
    return d
def live():
    return json.load(urllib.request.urlopen('http://192.168.1.213:8888/',timeout=5))['live']
rows=[]
def sampler():
    t0=time.time()
    while time.time()-t0<25:
        s=scrape(); s['t']=round(time.time()-t0,2); s.update({k:live()[k] for k in ('decode_tokens_per_second','connections','waiting')})
        rows.append(s); time.sleep(0.5)
th=threading.Thread(target=sampler); th.start()
body=json.dumps({"model":"DeepSeek-V4.1-Flash-1017","messages":[{"role":"user","content":"Count from 1 to 200 slowly."}],"max_tokens":400,"stream":True}).encode()
r=urllib.request.urlopen(urllib.request.Request('http://192.168.1.213:8888/v1/chat/completions',body,{'Content-Type':'application/json'}),timeout=120)
n=0; first=None; t0=time.time()
for chunk in r:
    if chunk.startswith(b'data:') and b'"content"' in chunk:
        n+=1
        if first is None: first=time.time()
th.join()
dur=time.time()-first if first else 0
print(f'client: chunks={n} ttft={first-t0:.2f}s decode={dur:.2f}s => {n/max(dur,1e-9):.1f} tok/s')
for r_ in rows:
    pools=' '.join(f'{k}={v:.4f}' for k,v in r_.items() if k.startswith('pool'))
    print(f"{r_['t']:5.1f} live={r_['decode_tokens_per_second']:5.1f} conn={r_['connections']} wait={r_['waiting']} run={r_['generation_tokens_running']:6.0f} {pools}")
