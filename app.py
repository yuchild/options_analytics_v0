import os
import streamlit as st
import plotly.express as px
import dashboard_data as d
st.set_page_config(page_title='Options Analytics',layout='wide')
# Cloud credentials are injected only on the server.
for key in ('OPTIONS_DSN','STOCK_DSN'):
    try:
        if key in st.secrets: os.environ[key]=st.secrets[key]
    except FileNotFoundError: pass
st.title('Options Analytics | Market monitor')
st.caption('Stored Yahoo Finance observations, not a real-time exchange feed. Times shown in UTC unless labeled otherwise.')
@st.cache_data(ttl=60,show_spinner=False)
def fetch(name,*args): return getattr(d,name)(*args)
if st.button('Refresh now'): st.cache_data.clear()
auto=st.toggle('Auto-refresh every 60 seconds',value=True)
@st.fragment(run_every=60 if auto else None)
def dashboard():
    try:
        u=fetch('universe'); symbols=sorted(u.symbol.unique())
        if not symbols: st.warning('No stocks in universe'); return
        a,b,c=st.columns(3)
        symbol=a.selectbox('Stock',symbols,index=symbols.index('AAPL') if 'AAPL' in symbols else 0)
        ex=fetch('expiries',symbol)
        expiry=b.selectbox('Expiration',ex.expiration.tolist(),key=f'exp_{symbol}') if not ex.empty else None
        days=c.selectbox('History window (days)',[1,7,30,90],index=2)
        st.caption(d.market_status()+' | Dashboard checked '+str(d.pd.Timestamp.now(tz='UTC')))
        if expiry is not None:
            chain=fetch('contracts',symbol,expiry); side=st.radio('Side',['call','put'],horizontal=True)
            choices=chain[chain.side==side]; labels=dict(zip(choices.contract_symbol,choices.strike))
            if labels:
                contract=st.selectbox('Strike / contract',list(labels),format_func=lambda x:f'{labels[x]} — {x}',key=f'contract_{symbol}_{expiry}_{side}')
                h=fetch('history',symbol,contract,days)
                if h.empty: st.info('No production history in selected window.')
                else:
                    st.caption(f'Latest contract observation: {h.observed_at.max()}')
                    for mode,g in h.groupby('mode'):
                        st.markdown(f'**{mode.title()} observations**')
                        for cols in [['last_price','bid','ask','midpoint'],['underlying_price'],['implied_volatility'],['volume','open_interest'],['trade_age_minutes']]:
                            st.plotly_chart(px.line(g,x='observed_at',y=cols,markers=True),use_container_width=True,key=f'{mode}_{cols[0]}')
                    st.dataframe(h.tail(100),hide_index=True)
        else: st.warning('No captured production expirations for this stock.')
        st.header('Database and storage'); db,parts=fetch('storage'); stock=fetch('stock_storage'); st.dataframe(d.pd.concat([db,stock]),hide_index=True); st.dataframe(parts,hide_index=True)
        st.header('Today’s updates'); st.dataframe(fetch('updates',d.today()),hide_index=True)
        st.header('Last two exchange sessions'); summary,runs=fetch('stability'); st.dataframe(summary,hide_index=True)
        if not runs.empty: st.plotly_chart(px.scatter(runs,x='slot',y='seconds',color='status',symbol='mode'),use_container_width=True)
        st.dataframe(runs,hide_index=True); st.dataframe(fetch('failures'),hide_index=True)
        st.header('Top three stocks per sector'); top,trends=fetch('sector_trends',7); st.dataframe(top,hide_index=True)
        sector=st.selectbox('Sector',sorted(top.sector_name.unique()))
        if not trends.empty:
            t=trends[trends.sector_name==sector]
            for mode,g in t.groupby('mode'):
                st.markdown(f'**{mode.title()} — captured chain metrics**')
                for metric in ['stock_price','mean_iv','reported_volume','open_interest','mean_spread','contracts']:
                    st.plotly_chart(px.line(g,x='slot',y=metric,color='symbol',line_dash='side',markers=True),use_container_width=True,key=f'sector_{mode}_{metric}')
        st.caption('Volume is provider-reported cumulative volume, not interval flow. Chain composition varies; stock price is the underlying quote averaged within captured chains.')
    except Exception as exc:
        st.error('Data unavailable. Verify database connectivity, permissions and schema. '+type(exc).__name__)
        st.stop()
dashboard()
