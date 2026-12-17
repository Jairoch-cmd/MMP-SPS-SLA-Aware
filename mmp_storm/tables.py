from validate import *
def table(df):
    print('| Índice | '+' | '.join(df.columns)+' |')
    print('|---|'+'---:|'*len(df.columns))
    for label,r in df.iterrows():
        print('| '+str(label)+' | '+' | '.join(f'{v:.3f}' for v in r)+' |')
    print()
def total(name):
    return pd.read_csv(out/f'{name}.csv').query("scene=='total'")
df=total('confirmation')
delta=total('differences')
print('\n## Resultados de confirmación\n')
print(f'Se verificaron {df.events.sum()} eventos en las 35 corridas. SLA en %, Δ en puntos porcentuales, latencias en ms y rep_s en réplica-segundos. DE es la desviación estándar muestral del SLA.\n')
g=df.groupby('policy')
t=g[['sla','rmse','mae','rep_s','backlog']].mean()
t['DE']=g.sla.std()
t['mediana']=g.sla.median()
t['Δ SLA']=delta.groupby('policy').sla.mean()
table(t.loc[policies])
table(g[['mean_ms','p95','p99','throughput','replicas','under','over']].mean().loc[policies])
print('### SLA por semilla, con exploración y confirmación en bloques separados\n')
for data in [total('paired'),df]:
    table(data.pivot(index='seed',columns='policy',values='sla')[policies])
print('### Diferencias de Asym-4 respecto a RMSE\n')
table(delta.query("policy=='Asym4'").set_index('seed')[['sla','rep_s','rmse','mean_ms','p95','backlog']])
print('### Incumplimiento medio por segmento de llegada (%)\n')
table(pd.read_csv(out/'confirmation.csv').pivot_table(index='policy',columns='scene',values='sla').loc[policies,scenes])
