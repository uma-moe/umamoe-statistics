"""Finite-campaign staged paired racing. Allocation heuristics are not tests.

Three fresh confirmation looks/day, alpha spent over 21 dates and each owner's
complete original ordered comparison family. No previous-day outcomes are pooled
into tests. The opponent mixture is immutable within today's confirmation looks.
"""
import collections,contextlib,datetime as dt,functools,gc,json,math,sqlite3

VERSION='paired-racing-v1'
CAMPAIGN_DAYS=21
CAMPAIGN_ALPHA=.05
LOOKS=3

def policy(day):
    assert 1<=day<=CAMPAIGN_DAYS,'CM campaign outside its 21-day inference budget'
    return {'version':VERSION,'campaignDays':CAMPAIGN_DAYS,'campaignDay':day,
            'campaignAlphaPerPlayer':CAMPAIGN_ALPHA,'confirmationLooksPerDay':LOOKS,
            'alphaPerLook':CAMPAIGN_ALPHA/CAMPAIGN_DAYS/LOOKS,
            'test':'one-sided exact paired McNemar; Holm over original ordered family',
            'betweenIdeaPracticalGap':None,'withinIdeaPolicyTie':None,
            'representativePolicy':'discovery point-best per role-aware idea; recency tie-break',
            'priorEvidence':'allocation warm start only; fresh confirmation evidence each day',
            'opponentMixture':'frozen player-balanced discovery representatives',
            'allocation':'initial equal coverage, then expected improvement heuristic with 10% coverage reserve',
            'guaranteeScope':'within player over 21 daily dates / 3 looks each; not catalogue-wide',
            'unresolvedPolicy':'retain; never force elimination at budget exhaustion'}

@functools.lru_cache(maxsize=10000)
def tail(a,b):
    n=a+b
    if n==0:return 1.
    if a<=0:return 1.
    if a>n:return 0.
    if a<=n/2:return max(0.,1-tail(b+1,a-1))
    term=math.exp(math.lgamma(n+1)-math.lgamma(a+1)-math.lgamma(n-a+1)-n*math.log(2))
    total=term
    for j in range(a,n):
        term*=(n-j)/(j+1);total+=term
        if term<=total*1e-15:break
    return min(1.,total)

def outcomes(path):
    values=collections.defaultdict(dict);contexts={}
    with contextlib.closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True)) as db:
        for team,context,slot,order,seed,gates,a,b,c in db.execute('SELECT focal_team,context_id,focal_slot,finishing_order,seed,gates,team0,team1,team2 FROM matchups ORDER BY id'):
            assert len(order)==9 and set(order)==set(range(9))
            slots=(a,b,c);assert slots[slot]==team
            identity=(slot,seed,gates,tuple(t for i,t in enumerate(slots) if i!=slot))
            if context in contexts:assert contexts[context]==identity,'Paired contexts differ'
            else:contexts[context]=identity
            assert context not in values[team]
            values[team][context]=int(order[0]//3==slot)
    return values

def compare(values,a,b):
    av=values.get(a,{});bv=values.get(b,{})
    shared=av.keys()&bv.keys()
    x=sum(av[c]>bv[c] for c in shared);y=sum(bv[c]>av[c] for c in shared)
    return {'reference':a,'candidate':b,'n':len(shared),'referenceOnlyWins':x,'candidateOnlyWins':y,
            'difference':(x-y)/len(shared) if shared else 0.,'p':tail(x,y) if shared else 1.}

def eliminate(active,original_sizes,values,alpha):
    retained={o:list(ids) for o,ids in active.items()};evidence=[]
    for owner,ids in active.items():
        family=[compare(values,a,b) for a in ids for b in ids if a!=b]
        family.sort(key=lambda t:t['p']);m=original_sizes[owner]*(original_sizes[owner]-1)
        assert len(family)<=m
        adjusted=0
        for rank,t in enumerate(family):
            # Untested original pairs have p=1 and rank after these tested pairs.
            adjusted=max(adjusted,min(1.,t['p']*(m-rank)));t['adjustedP']=adjusted
        significant=[t for t in family if t['n'] and t['adjustedP']<=alpha]
        dominated={t['candidate'] for t in significant}
        survivors=set(ids)-dominated
        if not survivors:continue # Conservative cycle guard: keep all unresolved.
        for candidate in sorted(dominated):
            direct=[t for t in significant if t['candidate']==candidate and t['reference'] in survivors]
            if not direct:continue
            t=min(direct,key=lambda r:r['adjustedP']);retained[owner].remove(candidate)
            evidence.append({'ownerIndex':int(owner),**t,'alpha':alpha})
        assert retained[owner]
    return retained,evidence

def priority(ids,values,discovery):
    def rate(i):
        v=values.get(i,{})
        return sum(v.values())/len(v) if v else discovery[i]['rate']
    best=max(ids,key=rate);score=0.
    for candidate in ids:
        if candidate==best:continue
        c=compare(values,best,candidate);n=c['n']
        if not n:score+=.5;continue
        gap=max(0.,c['difference'])
        variance=max(0.,(c['referenceOnlyWins']+c['candidateOnlyWins']+2)/(n+2)-gap*gap)
        sigma=math.sqrt(variance/max(1,n));z=gap/max(1e-15,sigma)
        score+=max(0.,sigma*math.exp(-z*z/2)/math.sqrt(2*math.pi)-gap*.5*math.erfc(z/math.sqrt(2)))
    return score

def allocation(active,eligible,values,discovery,budget,first=False):
    assert budget>0
    groups={o:ids for o,ids in active.items() if o in eligible and len(ids)>1}
    if not groups:groups=active # Calibration filler; no artificial eliminations.
    quotas={i:0 for ids in active.values() for i in ids}
    scores={o:1. if first else priority(ids,values,discovery) for o,ids in groups.items()}
    total=sum(scores.values());weights={o:.1/len(groups)+.9*(s/total if total else 1/len(groups)) for o,s in scores.items()}
    remaining=budget
    # At least one common context per affordable group. Large catalogues may
    # leave groups unsampled: they remain unresolved rather than being dropped.
    for owner in sorted(groups,key=lambda o:(-weights[o],int(o))):
        ids=groups[owner]
        if len(ids)<=remaining:
            for i in ids:quotas[i]+=1
            remaining-=len(ids)
    extra=remaining
    for owner,ids in groups.items():
        rounds=math.floor(extra*weights[owner]/len(ids))
        for i in ids:quotas[i]+=rounds
        remaining-=rounds*len(ids)
    # Remainder differs by <=1 within a player's alternatives, preserving pairs.
    ordered=sorted(groups,key=lambda o:(-weights[o],int(o)))
    while remaining:
        for owner in ordered:
            for i in groups[owner]:
                if not remaining:break
                quotas[i]+=1;remaining-=1
            if not remaining:break
    assert sum(quotas.values())==budget
    return {str(i):n for i,n in quotas.items()}

def catalogue_rows(folder):
    """Read only compact ownership rows from the normalized private catalogue."""
    path=folder/'team-catalog.private.sqlite'
    with contextlib.closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True)) as db:
        players={int(i):str(v) for i,v in db.execute('SELECT owner_index,viewer_id FROM players')}
        teams=[(int(i),int(o),str(s)) for i,o,s in db.execute('SELECT id,owner_index,signature FROM teams ORDER BY id')]
        assert len(players)==len(set(players.values()))
        assert all(owner in players for _,owner,_ in teams)
        return players,teams

def run(p,db,root,state,force):
    config=policy(state['campaignDay']);total=int(p.os.environ.get('CM20_SCREEN_BUDGET','1000000'))
    assert total>=12,'Adaptive budget must cover four nonempty stages'
    budgets=[total//5,total//5,3*total//10];budgets.append(total-sum(budgets))
    discovery_folder=root/'discovery'
    if not (discovery_folder/'manifest.json').exists():
        p.cleanup_generated(discovery_folder)
        p.run('build-cm20-screening.mjs',[root/'captures',discovery_folder],CM20_SCREEN_BUDGET=budgets[0],CM20_PRIORS=root/'priors.json',CM20_FORCE_SCREEN=int(force),CM20_RESET_EXCLUSIONS=int(force),CM20_JOB_BASENAME=p.remote_name(state,'discovery').removesuffix('.sqlite.gz'))
    status=p.collect(db,state,'discovery',discovery_folder)
    if state.get('probeEngine'):p.check_engine_compatibility(root,p.read(root/'probe'/'remote-status.json'),status,'adaptive-probe-to-screen')
    field=root/'selection-discovery'
    if not (field/'discovery-selection.json').exists():
        p.run('build-cm20-publication.mjs',[field],CM20_SCREEN_ROOT=discovery_folder,CM20_SELECT_ONLY=1,CM20_DISCOVERY_SELECTION=1)
    discovery=p.read(field/'discovery-selection.json');_,catalogue=catalogue_rows(discovery_folder)
    discovery_source=discovery['sourceSha256']
    sizes=collections.Counter(str(owner) for _,owner,_ in catalogue)
    active={str(v['ownerIndex']):v['selectedTeamIds'] for v in discovery['players']}
    frozen_field={o:list(ids) for o,ids in active.items()}
    metrics={t['id']:t for t in discovery['teams']}
    # Only compact ownership rows are retained between generator subprocesses.
    del catalogue,discovery
    gc.collect()
    eligible={o for o,ids in active.items() if any(metrics[i]['n'] for i in ids)}
    values=outcomes(discovery_folder/'result.sqlite');all_evidence=[];provenance=[]
    provenance.append({'stage':'discovery','races':budgets[0],'inputSha256':status['input_sha256'],'resultSha256':status['result_sha256']})
    for index,budget in enumerate(budgets[1:],1):
        stage=f'confirm-{index}';folder=root/stage;plan=root/(stage+'-plan.private.json')
        if not plan.exists():p.write(plan,{'sourceSha256':discovery_source,'quotas':allocation(active,eligible,values,metrics,budget,first=index==1),'opponentTeamIds':frozen_field})
        # The previous look's per-context dictionaries can be reconstructed
        # from its SQLite result after a restart and are replaced immediately
        # after this subprocess.  Drop them while Node builds the next input.
        del values
        gc.collect()
        if not (folder/'manifest.json').exists():
            p.cleanup_generated(folder)
            p.run('build-cm20-screening.mjs',[root/'captures',folder],CM20_SCREEN_BUDGET=budget,CM20_PRIORS=root/'priors.json',CM20_FORCE_SCREEN=1,CM20_RESET_EXCLUSIONS=int(force),CM20_SCREEN_PLAN=plan,CM20_JOB_BASENAME=p.remote_name(state,stage).removesuffix('.sqlite.gz'))
        result=p.collect(db,state,stage,folder)
        p.check_engine_compatibility(root,status,result,'adaptive-confirmation')
        values=outcomes(folder/'result.sqlite')
        active,evidence=eliminate(active,sizes,values,config['alphaPerLook'])
        all_evidence.extend({'look':index,**e} for e in evidence)
        p.write(root/(stage+'-decisions.private.json'),{'selectedTeamIds':active,'evidence':evidence,'policy':config})
        provenance.append({'stage':stage,'races':budget,'inputSha256':result['input_sha256'],'resultSha256':result['result_sha256']})
        state['adaptiveLookCompleted']=index;p.save(db,state)
    override={'sourceSha256':discovery_source,'selectedTeamIds':active,'policy':config,'budgetUsed':total,'stageProvenance':provenance,'evidence':all_evidence}
    p.write(root/'adaptive-selection.private.json',override)
    assert sum(v['races'] for v in provenance)==total
    return discovery_folder,status
