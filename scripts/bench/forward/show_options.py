import json, sys
for l in open(sys.argv[1]):
    try: r=json.loads(l)
    except ValueError: print(l[:260]); continue
    if 'lines_per_s' in r:
        print(r.get('option'), 'lines/s',r.get('lines_per_s'),'MB/min',r.get('mb_per_min'),'done',r.get('complete'),r.get('delivered'),'of',r.get('lines'),'in',r.get('seconds'),'s offered',r.get('offered_mb_min'),'cpu',r.get('cpu_cores'))
    else:
        print({k:v for k,v in r.items()})
