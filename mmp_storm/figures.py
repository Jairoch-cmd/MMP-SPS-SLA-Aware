"""Vector figures and 400 dpi print copies for the confirmation cohort."""
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib as mpl
mpl.use('Agg')
import matplotlib.pyplot as plt
from validate import policies,scenes,seeds,out
mpl.rcParams.update({'font.size':10,'pdf.fonttype':42,'axes.spines.top':False,
    'axes.spines.right':False,'axes.edgecolor':'#667788','axes.labelcolor':'#213144',
    'text.color':'#213144','axes.axisbelow':True})
labels=['RMSE','Asym-2','Asym-4','Asym-8','RMSE +10 %','SLA-Cost','Adaptive']
colors=['#334155','#527f99','#c54412','#006e66','#836193','#a16d18','#4561ae']
d=pd.read_csv(out/'confirmation.csv').query("scene=='total'")
ts=pd.read_csv(out/'confirmation_seconds.csv')
def save(fig,name):
    for ext in ['pdf','png']:
        fig.savefig(out/f'{name}.{ext}',dpi=400,bbox_inches='tight',metadata={'Creator':'MMP-SPS UDP'})
    plt.close(fig)
for k,x,name in [('sla','Eventos fuera del SLA (%)','01_sla'),('rmse','RMSE (eventos/s)','02_rmse'),
                 ('rep_s','Réplica-segundos lógicos','03_cost')]:
    fig,ax=plt.subplots(figsize=(7,3.5))
    for i,p in enumerate(policies):
        v=d[d.policy==p][k]
        ax.scatter(v,i+np.linspace(-.13,.13,len(v)),s=20,facecolor='white',edgecolor=colors[i])
        ax.scatter(v.mean(),i,c=colors[i],marker='D',s=42)
    ax.set_yticks(range(7),labels)
    ax.invert_yaxis()
    ax.grid(axis='x',alpha=.24)
    ax.set_xlabel(x)
    ax.set_title('Círculos por semilla · rombos para la media',loc='left',fontsize=10)
    save(fig,name)
fig,ax=plt.subplots(figsize=(7,4))
for i,p in enumerate(policies):
    v=d[d.policy==p]
    ax.scatter(v.rep_s,v.sla,alpha=.3,c=colors[i],s=24)
    ax.scatter(v.rep_s.mean(),v.sla.mean(),marker='D',c=colors[i],label=labels[i],edgecolor='white',s=75)
ax.set(xlabel='Réplica-segundos lógicos',ylabel='Eventos fuera del SLA (%)')
ax.grid(alpha=.2)
ax.legend(bbox_to_anchor=(1,1),frameon=False,title='Medias')
save(fig,'04_tradeoff')
fig,axes=plt.subplots(2,1,sharex=True,figsize=(8,5))
for i in [0,2]:
    v=ts[ts.policy==policies[i]].groupby('t').mean(numeric_only=True)
    for ax,k in zip(axes,['capacity','backlog']):
        ax.stairs(v[k],range(41),baseline=None,color=colors[i],label=labels[i],lw=1.8)
axes[0].stairs(v.traffic,range(41),baseline=None,color='#00867a',label='Tráfico',ls='--')
for ax in axes:
    for x in [10,30]:
        ax.axvspan(x,x+10,color='#edf2f7',zorder=-2)
    ax.set_xlim(0,40)
    ax.grid(axis='y',alpha=.2)
for i,s in enumerate(scenes):
    axes[0].text(i*10+5,1.04,s,transform=axes[0].get_xaxis_transform(),ha='center')
axes[0].set_ylabel('Tasa media (eventos/s)')
axes[1].set(ylabel='Cola media (eventos)',xlabel='Segundo de observación')
axes[0].legend(frameon=False,ncol=3,loc='lower left')
save(fig,'05_time')
fig,ax=plt.subplots(figsize=(7,3.6))
b=ax.boxplot([ts[ts.policy==p].error for p in policies],vert=False,patch_artist=True,
             flierprops={'markersize':2,'alpha':.45},medianprops={'color':'black'})
for box,c in zip(b['boxes'],colors):
    box.set_facecolor(c);box.set_alpha(.55)
ax.set_yticks(range(1,8),labels)
ax.invert_yaxis()
ax.axvline(0,ls=':',color='#344455')
ax.set_xlabel('Real − predicción (eventos/s)   ·   positivo indica subestimación')
save(fig,'06_errors')
