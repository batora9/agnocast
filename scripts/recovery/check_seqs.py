import csv,glob,re,sys
# Every message of every topic arrives once and in order, across a restart.
d=sys.argv[1]
def seqs(f): return [int(r['seq']) for r in csv.DictReader(open(f))]
ok=True
for pf in sorted(glob.glob(f'{d}/publisher_*_latencies.csv')):
    t=re.search(r'publisher_(\d+)_latencies', pf).group(1)
    pub=seqs(pf)
    contiguous = pub==list(range(pub[0],pub[-1]+1))
    print(f'pub topic {t}', len(pub), 'contiguous', contiguous)
    ok = ok and contiguous
    subs=sorted(glob.glob(f'{d}/subscriber_*_topic_{t}_latencies.csv'))
    if t == '0':
        subs += [f for f in sorted(glob.glob(f'{d}/subscriber_*_latencies.csv')) if '_topic_' not in f]
    for f in subs:
        s=seqs(f); dup=len(s)-len(set(s)); lo=max(pub[0],s[0]); hi=min(pub[-1],s[-1]); miss=sorted(x for x in set(pub)-set(s) if lo<=x<=hi)
        print(f.split('/')[-1], len(s), 'dups', dup, 'missing', len(miss), miss[:5], 'in order', s==sorted(s))
        ok = ok and dup==0 and not miss
print('RESULT', 'OK' if ok else 'NG')
