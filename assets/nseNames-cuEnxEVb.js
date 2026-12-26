import{w as at,v as st,dz as ot,cM as ke,cN as Fe}from"./index-BqJENCrk.js";import{p as it}from"./fetchClient-DrmvbTlD.js";import{c as ct}from"./marketSession-KcWvRFxE.js";const Ie="newsapp.market-s.cache.v1",lt=6,ut=2,dt=6e3,Me=15e3,ft=3e4,Et=15*6e4,It=60;class W extends Error{constructor(t){super(t),this.name="DoubtfulValue"}}const He=Object.freeze({value:null,asOf:null,checkedAt:null,okAt:null,sourceId:null,sourceLabel:null,busy:!1,error:null,failures:0,fallback:!1,retained:!1,confirmedAt:null,disputed:null}),mt=["value","asOf","checkedAt","okAt","sourceId","sourceLabel","fallback","confirmedAt","disputed"],ce=e=>e?.name==="AbortError",le=e=>e?.name==="TimeoutError"?"no answer in time":e?.status?"answered with error "+e.status:String(e?.message||"did not answer").slice(0,160);function pt({clock:e=Date.now,setTimer:t=setTimeout,maxParallel:n=lt,maxPerProvider:r=ut,gaps:a={}}={}){const s=[],o=new Map,i=new Map;let u=0,d=null;function c(){let m=1/0;for(let p=0;p<s.length&&u<n;){const N=s[p];if(N.signal?.aborted){s.splice(p,1),N.reject(N.signal.reason);continue}const h=(a[N.provider]??0)-(e()-(i.get(N.provider)??-1/0));if((o.get(N.provider)??0)>=r||h>0){h>0&&(m=Math.min(m,h)),p+=1;continue}s.splice(p,1),I(N)}m<1/0&&d===null&&(d=t(()=>{d=null,c()},m))}function I(m){u+=1,o.set(m.provider,(o.get(m.provider)??0)+1),i.set(m.provider,e()),Promise.resolve().then(m.run).then(m.resolve,m.reject).finally(()=>{u-=1,o.set(m.provider,o.get(m.provider)-1),c()})}return{add(m,p,N){return new Promise((h,L)=>{s.push({provider:m,run:p,signal:N,resolve:h,reject:L}),c()})},size:()=>({waiting:s.length,running:u})}}function At(e){const t=e.get(Ie);if(!t||t.version!==1||typeof t.items!="object"||!t.items)return{items:{},sources:{}};const n={};for(const[r,a]of Object.entries(t.items))a&&typeof a=="object"&&a.value!=null&&Number.isFinite(a.okAt)&&(n[r]={...He,...a,busy:!1,error:null,failures:0,retained:!0});return{items:n,sources:t.sources&&typeof t.sources=="object"?t.sources:{}}}const Ot={get:e=>st(e,null),set:(e,t)=>at(e,t)};function cn({describeItem:e,clock:t=Date.now,setTimer:n=setTimeout,clearTimer:r=clearTimeout,storage:a=Ot,queue:s=pt({clock:t,setTimer:n}),isVisible:o=()=>!0,isOnline:i=()=>!0,timeoutMs:u=dt}={}){const d=At(a),c=new Map(Object.entries(d.items)),I=new Map(Object.entries(d.sources)),m=new Map,p=new Map,N=new Map,h=new Set;let L=!1,b=null,T=null,_=0,Le=Object.freeze({items:Object.fromEntries(c),sources:Object.fromEntries(I)});function ae(){Le=Object.freeze({items:Object.fromEntries(c),sources:Object.fromEntries(I)});for(const l of h)l()}function se(){T===null&&(T=n(()=>{T=null,be()},400))}function be(){const l=[...c].filter(([f,A])=>A.value!=null&&e(f)?.keep!==!1).sort((f,A)=>A[1].okAt-f[1].okAt).slice(0,It).map(([f,A])=>[f,Object.fromEntries(mt.map(w=>[w,A[w]]))]);a.set(Ie,{version:1,items:Object.fromEntries(l),sources:Object.fromEntries(I)})}const P=l=>c.get(l)??He;function F(l,f){c.set(l,{...P(l),...f}),ae()}function H(l,f,A){I.set(l.id,{...I.get(l.id),label:l.label,item:f,...A})}function Te(l){const f=P(l);return f.failures>0?(f.checkedAt??0)+Math.min(Et,ft*2**(f.failures-1)):f.okAt===null?0:e(l)?.nextDue(f.okAt,f)??1/0}async function ge(l,f,A){return s.add(l.provider??l.id,async()=>{const w=new AbortController,C=()=>w.abort(A.reason);A.addEventListener("abort",C,{once:!0});let O;const D=new Promise((B,R)=>{O=n(()=>{const z=Object.assign(new Error("no answer in time"),{name:"TimeoutError"});w.abort(z),R(z)},l.timeoutMs??u)});try{return await Promise.race([l.load({...f,signal:w.signal}),D])}finally{r(O),A.removeEventListener("abort",C)}},A)}async function nt(l,f,A){const{signal:w}=A,C=P(l).value;let O=null,D=null;for(const[B,R]of f.sources.entries()){const z=t();try{const S=await ge(R,{now:z,held:C},w);if(w.throwIfAborted(),S==null)throw new Error("sent no usable data");const ie=f.asOf(S);if(!Number.isFinite(ie))throw new Error("sent no date");if(ie>t()+36*36e5)throw new Error("sent a date in the future");if(C!=null&&ie<f.asOf(C))throw new Error("sent older data than shown");try{f.check?.(S,{held:C,now:t(),peek:K=>P(K).value})}catch(K){if(!(K instanceof W))throw K;if(O&&f.agree?.(O.value,S))return{value:O.value,source:O.source,index:O.index};throw O??={value:S,source:R,index:B},K}return O&&f.agree?.(O.value,S)?(H(O.source,l,{okAt:t(),error:null}),{value:O.value,source:O.source,index:O.index}):(H(R,l,{okAt:t(),error:null}),{value:S,source:R,index:B})}catch(S){if(w.aborted||ce(S))throw S;D=S,H(R,l,{failedAt:t(),error:le(S)})}}throw D??new Error("no source is set up")}function _e(l){if(p.has(l))return p.get(l).promise;const f=e(l);if(!f)return Promise.resolve(null);const A=new AbortController,w=_;F(l,{busy:!0});const C=nt(l,f,A).then(({value:O,source:D,index:B})=>{if(w!==_)return null;const R=t();return F(l,{value:O,asOf:f.asOf(O),checkedAt:R,okAt:R,sourceId:D.id,sourceLabel:D.label,busy:!1,error:null,failures:0,fallback:B>0,retained:!1}),se(),f.confirm&&f.confirm.source.id!==D.id&&rt(l,f,O,A.signal),O}).catch(O=>{if(w!==_)return null;if(A.signal.aborted||ce(O))return F(l,{busy:!1}),null;const D=P(l);return F(l,{busy:!1,checkedAt:t(),error:le(O),failures:D.failures+1,retained:D.value!=null}),se(),null}).finally(()=>{p.get(l)?.controller===A&&(p.delete(l),oe())});return p.set(l,{promise:C,controller:A}),C}async function rt(l,f,A,w){const{source:C,every:O,agree:D}=f.confirm;if(t()-(P(l).confirmedAt??-1/0)<O)return;const B=_;try{const R=await ge(C,{now:t(),held:null},w);if(B!==_)return;H(C,l,{okAt:t(),error:null}),F(l,{confirmedAt:t(),disputed:D(A,R)?null:C.label}),se()}catch(R){if(B!==_||ce(R))return;H(C,l,{failedAt:t(),error:le(R)}),ae()}}const ye=()=>L&&o()&&i();function oe(){if(b!==null&&(r(b),b=null),!ye())return;const l=Math.min(...[...m.keys()].filter(f=>!p.has(f)).map(Te));Number.isFinite(l)&&(b=n(()=>{b=null,j()},Math.min(2**31-1,Math.max(0,l-t()))))}function j(){if(!ye())return;const l=t();for(const f of m.keys())!p.has(f)&&Te(f)<=l&&_e(f);oe()}return{subscribe(l){return h.add(l),()=>h.delete(l)},getSnapshot:()=>Le,read:P,watch(l){for(const f of l)m.set(f,(m.get(f)??0)+1);return j(),()=>{for(const f of l){const A=(m.get(f)??1)-1;if(A>0){m.set(f,A);continue}m.delete(f)}oe()}},refresh(l=[...m.keys()]){if(!i())return Promise.resolve([]);const f=t(),A=[];for(const w of l)f-(N.get(w)??-1/0)<Me||f-(P(w).okAt??-1/0)<Me||(N.set(w,f),A.push(_e(w)));return Promise.all(A)},start(){L=!0,j()},stop(){L=!1,b!==null&&(r(b),b=null),T!==null&&(r(T),T=null,be())},wake(){j()},clear(){_+=1;for(const{controller:l}of p.values())l.abort();p.clear(),c.clear(),I.clear(),N.clear(),a.set(Ie,{version:1,items:{},sources:{}}),ae(),j()}}}const Nt=Object.freeze(["LINK","EMBED","BROWSER_FETCH","LOCAL_DISPLAY","LOCAL_CALCULATE","PUBLIC_SNAPSHOT"]),me="nse-mcp-dashboard",wt="https://www.nseindia.in/nse-mcp",J="ecb-fx-reference",X="all-rates-today-ecb",je="https://allratestoday.com/",q="currency-api-pages",$="currency-api-jsdelivr",Z="gold-api",pe="goldprice-dev",Ae="tradingview-fx",ln=Object.freeze(["OMR","USD","EUR","GBP"]),Oe="tradingview-commodities",ht=Object.freeze(["USD","EUR","GBP"]),Ct="https://www.plenitude.co.in",Rt=Object.freeze(["nifty-50","bse-sensex","nifty-bank","nifty-midcap-150","nifty-smallcap-250","nifty-next-50","nifty-500","nifty-it","nifty-financial-services","india-vix"]),Dt=Object.freeze(["gold","silver","crude-oil","natural-gas","copper"]),St="https://cbo.gov.om/Pages/FixedPeg.aspx",E=(e,t,n,r,a,s,o)=>Object.freeze({id:e,publisher:t,accessMode:n,rights:r,actions:Object.freeze(a),url:s,notes:o}),Pe=Object.freeze({"tradingview-bse":E("tradingview-bse","TradingView","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://www.tradingview.com/widget/","Opt-in BSE display; no extraction"),[Ae]:E(Ae,"TradingView","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://www.tradingview.com/markets/currencies/","Existing attributed INR currency board; no extraction or native rates"),"tradingview-global-indices":E("tradingview-global-indices","TradingView","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://www.tradingview.com/widget/","Opt-in global indices display; no extraction"),[Oe]:E(Oe,"TradingView","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://www.tradingview.com/widget/","Opt-in commodities & bullion display; no extraction"),"alpha-nifty-heatmap":E("alpha-nifty-heatmap","AlphaTradeAI","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://alphatradeai.in/widgets","Attributed NIFTY 50, Bank NIFTY and sector heatmaps only. No extraction or calculation."),"plenitude-nse-indices":E("plenitude-nse-indices","Plenitude Connect","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://www.plenitude.co.in/pages/tools/embed-widgets","Provider-hosted market, index, sector, stock, fund, commodity, IPO, and results widgets; no extraction"),[pe]:E(pe,"GoldPrice.dev","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://goldprice.dev/widgets/gold-price","Provider-hosted XAU/USD spot gold widget fallback; no extraction"),"nse-indices":E("nse-indices","NSE","OFFICIAL_LINK","LINK_ONLY",["LINK"],"https://www.nseindia.com/market-data/live-market-indices","No native price redistribution"),"nse-equities":E("nse-equities","NSE","OFFICIAL_LINK","LINK_ONLY",["LINK"],"https://www.nseindia.com/market-data/live-equity-market","No native price redistribution"),[me]:E(me,"NSE","DIRECT_ON_DEMAND","NO_PUBLICATION",["LINK","LOCAL_DISPLAY"],wt,"On-demand official MCP data for the local dashboard; no archive, CSV or public snapshot"),"nse-ipo":E("nse-ipo","NSE","OFFICIAL_LINK","LINK_ONLY",["LINK"],"https://www.nseindia.com/market-data/all-upcoming-issues-ipo","No fake verified-empty status"),"bse-ipo":E("bse-ipo","BSE","OFFICIAL_LINK","LINK_ONLY",["LINK"],"https://www.bseindia.com/markets/PublicIssues/IPOIssues_new.aspx","No fake verified-empty status"),"amfi-nfo":E("amfi-nfo","AMFI","OFFICIAL_LINK","LINK_ONLY",["LINK"],"https://www.amfiindia.com/","Do not republish AMFI bulk NAV/NFO data"),mfapi:E("mfapi","MFapi","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://www.mfapi.in/docs/","Personal browser directory metadata and scheme-specific request; original NAV date; no public snapshot"),frankfurter:E("frankfurter","Frankfurter","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://frankfurter.dev/","Automatic USD/INR, EUR/INR and GBP/INR require the ECB dataset; OMR/INR supports fallback deliveries"),[J]:E(J,"European Central Bank","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://data.ecb.europa.eu/methodology/exchange-rates","Attributed daily ECB INR reference and same-date USD or GBP crosses"),[X]:E(X,"AllRatesToday","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH"],je,"Browser display of the latest ECB reference requires a visible AllRatesToday link"),[q]:E(q,"Currency API (Pages)","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://latest.currency-api.pages.dev/","Open-source daily currency rates JSON via Cloudflare Pages"),[$]:E($,"Currency API (jsDelivr)","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@latest/v1/currencies/omr.json","Open-source daily currency rates JSON fallback via jsDelivr CDN"),[Z]:E(Z,"Gold API","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://gold-api.com/assets/gold","Indicative live gold, silver, platinum and copper prices in USD"),"cbo-omr-peg":E("cbo-omr-peg","Central Bank of Oman","OFFICIAL_LINK","LINK_ONLY",["LINK"],St,"Published USD peg used in a separately labeled app estimate"),"world-bank":E("world-bank","World Bank","LICENSED_OPEN_DATA","NO_PUBLICATION",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://data.worldbank.org/","Indicator-specific license review pending"),"pib-economy-news":E("pib-economy-news","Press Information Bureau","LICENSED_OPEN_DATA","OPEN_LICENSE_CONFIRMED",["LINK","BROWSER_FETCH"],"https://www.pib.gov.in/AllRelease.aspx?lang=1&reg=20","Attributed releases are validated by the economy feed contract"),"er-api":E("er-api","ExchangeRate-API","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://www.exchangerate-api.com","Free daily rates; needs a visible credit link; no republishing"),"binance-data":E("binance-data","Binance public data","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://www.binance.com/en/markets","Market-data-only address; crypto prices in USDT"),coinbase:E("coinbase","Coinbase","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://www.coinbase.com/converter","Second source for crypto prices"),bis:E("bis","Bank for International Settlements","LICENSED_OPEN_DATA","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://data.bis.org/topics/CBPOL","Central bank policy rates with their own dates"),"captnemo-nav":E("captnemo-nav","captnemo","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH","LOCAL_CALCULATE"],"https://mf.captnemo.in/","Second source for fund NAV by ISIN; personal browser display only"),"news-pulse":E("news-pulse","Pulse by Zerodha","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH"],"https://pulse.zerodha.com/","Headline, time and link only, read through Feedr or rss2json; opens the publisher page"),"news-mint":E("news-mint","Mint","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH"],"https://www.livemint.com/rss","Feed for personal, non-commercial reading; headline, time and link only"),"news-line":E("news-line","BusinessLine","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH"],"https://www.thehindubusinessline.com/rssfeeds/","Feed for personal, non-commercial reading; headline, time and link only"),"news-rbi":E("news-rbi","Reserve Bank of India","DIRECT_ON_DEMAND","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH"],"https://www.rbi.org.in/Scripts/BS_PressReleaseDisplay.aspx","Press release titles, reproduced with the RBI named as source"),"shared-lists":E("shared-lists","Shared lists","LICENSED_OPEN_DATA","BROWSER_DIRECT_CONDITIONAL",["LINK","BROWSER_FETCH"],"https://github.com/"+ot,"Names of stocks and funds the owner shares in a public text file; no prices"),"trendlyne-widgets":E("trendlyne-widgets","Trendlyne","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://trendlyne.com/web-widget/showcase","Free widgets Trendlyne offers for other sites; shown whole, never read"),"tradingview-market-info":E("tradingview-market-info","TradingView","PROVIDER_EMBED","DISPLAY_PROVIDER_ONLY",["LINK","EMBED"],"https://www.tradingview.com/widget/","News, screener and economic calendar widgets; shown whole, never read"),upstox:E("upstox","Upstox","DIRECT_ON_DEMAND","NO_PUBLICATION",["LINK"],"https://upstox.com/developer/api-documentation/","Private use on the owner's own PC in Market_B only; never on a public page"),"newsnweather-market-news":E("newsnweather-market-news","NewsnWeather editorial","USER_LOCAL","LOCAL_ONLY",["LOCAL_CALCULATE"],null,"Reuse qualified existing news only"),"personal-local":E("personal-local","User device","USER_LOCAL","LOCAL_ONLY",["LOCAL_CALCULATE"],null,"Never upload local holdings or transaction details")});function Ke(e){return Object.hasOwn(Pe,e)?Pe[e]:null}function Lt(e,t){if(!Nt.includes(t))return!1;const n=Ke(e);return!!(n&&t!=="PUBLIC_SNAPSHOT"&&n.actions.includes(t))}const bt=Object.freeze({"tradingview-bse":Object.freeze(["www.tradingview.com","s3.tradingview.com","s.tradingview.com"]),[Ae]:Object.freeze(["www.tradingview.com","s3.tradingview.com","s.tradingview.com"]),"tradingview-global-indices":Object.freeze(["www.tradingview.com","s3.tradingview.com","s.tradingview.com"]),[Oe]:Object.freeze(["www.tradingview.com","s3.tradingview.com","s.tradingview.com"]),"alpha-nifty-heatmap":Object.freeze(["alphatradeai.in"]),"plenitude-nse-indices":Object.freeze(["www.plenitude.co.in"]),[pe]:Object.freeze(["goldprice.dev","www.goldprice.dev"]),"nse-indices":Object.freeze(["www.nseindia.com"]),"nse-equities":Object.freeze(["www.nseindia.com"]),[me]:Object.freeze(["www.nseindia.in","mcp.nseindia.in"]),"nse-ipo":Object.freeze(["www.nseindia.com"]),"bse-ipo":Object.freeze(["www.bseindia.com"]),"amfi-nfo":Object.freeze(["www.amfiindia.com"]),mfapi:Object.freeze(["www.mfapi.in","api.mfapi.in"]),frankfurter:Object.freeze(["frankfurter.dev","api.frankfurter.dev"]),[J]:Object.freeze(["data.ecb.europa.eu","data-api.ecb.europa.eu"]),[X]:Object.freeze(["allratestoday.com"]),[q]:Object.freeze(["latest.currency-api.pages.dev"]),[$]:Object.freeze(["cdn.jsdelivr.net"]),[Z]:Object.freeze(["api.gold-api.com","gold-api.com"]),"cbo-omr-peg":Object.freeze(["cbo.gov.om"]),"world-bank":Object.freeze(["data.worldbank.org","api.worldbank.org"]),"pib-economy-news":Object.freeze(["www.pib.gov.in","pib.gov.in"]),"er-api":Object.freeze(["www.exchangerate-api.com","open.er-api.com"]),"binance-data":Object.freeze(["www.binance.com","data-api.binance.vision"]),coinbase:Object.freeze(["www.coinbase.com","api.coinbase.com"]),bis:Object.freeze(["data.bis.org","stats.bis.org"]),"captnemo-nav":Object.freeze(["mf.captnemo.in"]),"shared-lists":Object.freeze(["raw.githubusercontent.com","github.com"]),"news-pulse":Object.freeze(["pulse.zerodha.com","www.feedrapp.info","api.rss2json.com"]),"news-mint":Object.freeze(["www.livemint.com","www.feedrapp.info","api.rss2json.com"]),"news-line":Object.freeze(["www.thehindubusinessline.com","www.feedrapp.info","api.rss2json.com"]),"news-rbi":Object.freeze(["www.rbi.org.in","www.feedrapp.info","api.rss2json.com"]),"trendlyne-widgets":Object.freeze(["trendlyne.com"]),"tradingview-market-info":Object.freeze(["www.tradingview.com","s3.tradingview.com","s.tradingview.com"]),upstox:Object.freeze(["upstox.com"]),"newsnweather-market-news":Object.freeze([]),"personal-local":Object.freeze([])});function Y(e,t){if(typeof t!="string"||!Ke(e))return!1;try{const n=new URL(t);return n.protocol==="https:"&&!n.username&&!n.password&&(!n.port||n.port==="443")&&(bt[e]||[]).includes(n.hostname)}catch{return!1}}function xe(e){if(!ht.includes(e))throw new Error("Unsupported ECB INR reference");return e==="EUR"?["INR"]:[e,"INR"]}function Tt(e){return"https://data-api.ecb.europa.eu/service/data/EXR/D."+xe(e).join("+")+".EUR.SP00.A"}function gt(e){return je+"api/compat/frankfurter/latest?from=EUR&to="+xe(e).join(",")}function un(e,t,n){if(!Y(e,t))return!1;const r=/^FX:(USD|EUR|GBP)\/INR$/.exec(n??"");if(!r)return!1;const[,a]=r;if(e===X)return t===gt(a);const s=new URL(t);return e===J&&!s.hash&&s.origin+s.pathname===Tt(a)}const Ge=Object.freeze({theme:e=>e==="light"||e==="dark",density:e=>e==="compact"||e==="comfortable",corners:e=>e==="rounded"||e==="square",accent:e=>/^[0-9a-fA-F]{6}$/.test(e)}),Ye=Object.freeze({"/embed/market":{required:[],params:{count:e=>["1","3","5"].includes(e)}},"/embed/indices":{required:[],params:{list:e=>{const t=e.split(",").filter(Boolean);return t.length>=1&&t.length<=8&&t.every(n=>Rt.includes(n))}}},"/embed/sectors":{required:[],params:{count:e=>["8","12","16"].includes(e)}},"/embed/commodities":{required:[],params:{list:e=>{const t=e.split(",").filter(Boolean);return t.length>=1&&t.length<=5&&t.every(n=>Dt.includes(n))}}},"/embed/ipo":{required:[],params:{show:e=>["open","upcoming","all"].includes(e),count:e=>["3","5","8","10"].includes(e)}},"/embed/results":{required:[],params:{days:e=>["3","5","7"].includes(e),count:e=>["3","4","6","8"].includes(e)}},"/embed/stock":{required:["symbol"],params:{symbol:e=>/^[A-Z0-9&-]{1,20}$/.test(e)}},"/embed/fund":{required:["code"],params:{code:e=>/^\d{3,8}$/.test(e)}}});function _t(e){if(!Y("plenitude-nse-indices",e))return!1;try{const t=new URL(e);if(t.hash)return!1;const n=Ye[t.pathname];if(!n)return!1;for(const r of n.required)if(!t.searchParams.has(r))return!1;for(const[r,a]of t.searchParams.entries()){const s=n.params[r]||Ge[r];if(!s||!s(a))return!1}return!0}catch{return!1}}function dn(e,t={},n={}){const r="/embed/"+String(e||"").trim().toLowerCase();if(!Object.hasOwn(Ye,r))throw new Error("Unsupported Plenitude embed widget: "+e);const a=new URL(Ct+r);for(const[o,i]of Object.entries(t||{}))i!=null&&i!==""&&a.searchParams.set(o,Array.isArray(i)?i.join(","):String(i));for(const[o,i]of Object.entries(n||{}))i!=null&&i!==""&&Object.hasOwn(Ge,o)&&a.searchParams.set(o,String(i));const s=a.toString();if(!_t(s))throw new Error("Invalid Plenitude embed parameters for "+r);return s}function fn(e,t,n){if(!Y(e,t))return!1;const r=/^FX:([A-Z]{3})\/([A-Z]{3})$/.exec(n??"");if(!r||r[1]===r[2])return!1;const a=r[1].toLowerCase();try{const s=new URL(t);if(s.search||s.hash)return!1;if(e===q)return s.pathname===`/v1/currencies/${a}.json`;if(e===$){const o=/^\/npm\/@fawazahmed0\/currency-api@(latest|\d{4}-\d{2}-\d{2})\/v1\/currencies\/([a-z]{3})\.json$/.exec(s.pathname);return!!(o&&o[2]===a)}return!1}catch{return!1}}function yt(e="XAU"){const t=String(e||"").trim().toUpperCase();if(t!=="XAU"&&t!=="XAG")throw new Error("Unsupported Gold API metal: "+t);return`https://api.gold-api.com/price/${t}`}function En(e,t){if(!Y(Z,e))return!1;const n=/^COMMODITY:(XAU|XAG)\/USD$/.exec(t??"");return n?e===yt(n[1]):!1}async function ze(e,{fetchImpl:t=fetch,signal:n,timeoutMs:r=8e3,maxBytes:a=2*1024*1024}={}){if(n?.aborted)throw Object.assign(new Error("Request cancelled"),{name:"AbortError"});const s=new AbortController,o=()=>s.abort();n?.addEventListener("abort",o,{once:!0});let i;const u=new Promise((d,c)=>{i=setTimeout(()=>{s.abort(),c(Object.assign(new Error("Market source deadline exceeded"),{name:"TimeoutError"}))},r)});try{const d=(async()=>{const c=await t(e,{signal:s.signal});if(!c?.ok){const p=new Error(`Source returned HTTP ${c?.status??"unavailable"}`);throw p.status=c?.status,p.retryAfter=c?.headers?.get?.("Retry-After")??null,p}const I=Number(c.headers?.get?.("content-length"));if(Number.isFinite(I)&&I>a)throw new Error("Market source response exceeds byte limit");const m=c.headers?.get?.("content-type")||"";if(/\btext\/html\b/i.test(m))throw new Error("Source returned HTML rather than JSON");if(c.body?.getReader){const p=c.body.getReader();let N=0;const h=[];try{for(;;){const{done:T,value:_}=await p.read();if(T)break;if(N+=_?.byteLength||0,N>a)throw new Error("Market source response exceeds byte limit");h.push(_)}}finally{p.releaseLock?.()}const L=new Uint8Array(N);let b=0;for(const T of h)L.set(T,b),b+=T.byteLength;return JSON.parse(new TextDecoder().decode(L))}if(typeof c.text=="function"){const p=await c.text();if(new TextEncoder().encode(p).length>a)throw new Error("Market source response exceeds byte limit");return JSON.parse(p)}return c.json()})();return await Promise.race([d,u])}catch(d){throw n?.aborted&&d?.name!=="AbortError"?Object.assign(new Error("Request cancelled"),{name:"AbortError"}):d}finally{clearTimeout(i),n?.removeEventListener("abort",o),s.abort()}}const Ve=(e,t)=>fetch(e,{...t,credentials:"omit",referrerPolicy:"no-referrer",redirect:"error",cache:"no-store"});function We(e,t){if(!Lt(e,"BROWSER_FETCH")||!Y(e,t))throw new Error("is not on the list of allowed sources")}async function v(e,t,n,r=512*1024){return We(e,t),ze(t,{signal:n,maxBytes:r,timeoutMs:2e4,fetchImpl:Ve})}const In=async(e,t,n=512*1024)=>ze(it(e),{signal:t,maxBytes:n,timeoutMs:2e4,fetchImpl:(r,a)=>fetch(r,{...a,cache:"no-cache"})});async function mn(e,t,n,r=128*1024){We(e,t);const a=await Ve(t,{signal:n});if(!a.ok)throw Object.assign(new Error("Source returned HTTP "+a.status),{status:a.status});const s=await a.text();if(s.length>r)throw new Error("Source response is too large");return s}const ee=e=>typeof e=="string"&&/^\d{4}-\d{2}-\d{2}$/.test(e)&&Number.isFinite(Date.parse(e))&&new Date(Date.parse(e)).toISOString().slice(0,10)===e,g=e=>typeof e=="number"&&Number.isFinite(e)&&e>0,Je=e=>new Date(e).toISOString().slice(0,10),Mt=(e,t)=>Je(e-t*864e5),Xe=Object.freeze({BTC:"Bitcoin",ETH:"Ethereum",SOL:"Solana",XRP:"XRP",BNB:"BNB",ADA:"Cardano",DOGE:"Dogecoin",TRX:"TRON",LINK:"Chainlink",AVAX:"Avalanche"}),pn=Object.freeze(["BTC","ETH","SOL"]),qe=Object.keys(Xe),Pt="https://data-api.binance.vision/api/v3/ticker/24hr?symbols="+encodeURIComponent(JSON.stringify(qe.map(e=>e+"USDT"))),Bt="https://api.coinbase.com/v2/exchange-rates?currency=USD";function vt(e){if(!Array.isArray(e))throw new Error("sent an unexpected reply");const t={};let n=0;for(const r of e){const a=String(r?.symbol).replace(/USDT$/,""),s=Number(r?.lastPrice),o=Number(r?.priceChangePercent);!Xe[a]||!g(s)||!Number.isFinite(o)||(t[a]={usd:s,change:o/100},n=Math.max(n,Number(r.closeTime)||0))}if(!t.BTC||!n)throw new Error("sent no Bitcoin price");return{coins:t,at:n}}function Ut(e,t){const n=e?.data?.currency==="USD"?e.data.rates:null,r={};for(const a of qe){const s=Number(n?.[a]);g(s)&&(r[a]={usd:1/s,change:null})}if(!r.BTC)throw new Error("sent no Bitcoin price");return{coins:r,at:t}}const An=[{id:"binance-data",label:"Binance public data",load:async({signal:e})=>vt(await v("binance-data",Pt,e))},{id:"coinbase",label:"Coinbase",load:async({signal:e,now:t})=>Ut(await v("coinbase",Bt,e),t)}],Be=365.25;function x(e){if(typeof e!="string")return null;const t=e.trim();let n,r,a;const s=/^(\d{4})-(\d{2})-(\d{2})$/.exec(t),o=/^(\d{2})-(\d{2})-(\d{4})$/.exec(t);if(s)n=Number(s[1]),r=Number(s[2]),a=Number(s[3]);else if(o)a=Number(o[1]),r=Number(o[2]),n=Number(o[3]);else return null;if(n<1950||n>2100||r<1||r>12||a<1||a>31)return null;const i=new Date(Date.UTC(n,r-1,a));if(i.getUTCFullYear()!==n||i.getUTCMonth()!==r-1||i.getUTCDate()!==a)return null;const u=String(r).padStart(2,"0"),d=String(a).padStart(2,"0");return`${n}-${u}-${d}`}function V(e,t){const n=x(e),r=x(t);if(!n||!r)return NaN;const[a,s,o]=n.split("-").map(Number),[i,u,d]=r.split("-").map(Number),c=Date.UTC(a,s-1,o),I=Date.UTC(i,u-1,d);return Math.round((c-I)/864e5)}function kt(e,{months:t=0,years:n=0}={}){const r=x(e);if(!r)return null;const[a,s,o]=r.split("-").map(Number);let i=a-(n||0),u=s-(t||0);for(;u<1;)u+=12,i-=1;const d=new Date(Date.UTC(i,u,0)).getUTCDate(),c=Math.min(o,d),I=String(u).padStart(2,"0"),m=String(c).padStart(2,"0");return`${i}-${I}-${m}`}function te(e){if(!Array.isArray(e))return[];const t=[];for(const a of e){if(!a)continue;const s=x(a.date),o=typeof a.nav=="number"?a.nav:Number(a.nav);s&&Number.isFinite(o)&&o>0&&t.push({date:s,nav:Math.round(o*1e4)/1e4})}const n=new Map;for(const a of t)n.set(a.date,a);const r=Array.from(n.values());return r.sort((a,s)=>a.date.localeCompare(s.date)),r}function On(e=[],t=null){const n=te(e),r=(d="NO_DATA")=>({available:!1,returnPercent:null,isCagr:!1,reason:d}),a=[{key:"1M",label:"1 Month",months:1,years:0},{key:"3M",label:"3 Months",months:3,years:0},{key:"6M",label:"6 Months",months:6,years:0},{key:"1Y",label:"1 Year",months:0,years:1},{key:"3Y",label:"3 Years",months:0,years:3},{key:"5Y",label:"5 Years",months:0,years:5}],s={"1M":r(),"3M":r(),"6M":r(),"1Y":r(),"3Y":r(),"5Y":r(),ALL:r()};if(n.length<2)return s;let o=n[n.length-1];if(t){const d=x(t);if(d){const c=n.filter(I=>I.date<=d);if(c.length>=2)o=c[c.length-1];else return s}}for(const d of a){const c=kt(o.date,{months:d.months,years:d.years});if(!c)continue;let I=null;for(let h=n.length-1;h>=0;h--){const L=n[h];if(L.date>c)continue;if(V(c,L.date)<=7){I=L;break}else break}if(!I){s[d.key]=r("INSUFFICIENT_WINDOW_COVERAGE");continue}const m=V(o.date,I.date);if(m<=0){s[d.key]=r("ZERO_ELAPSED_DAYS");continue}const p=d.years>=3;let N;if(!p)N=(o.nav-I.nav)/I.nav*100;else{const h=o.nav/I.nav;N=(Math.pow(h,Be/m)-1)*100}s[d.key]={available:!0,returnPercent:Math.round(N*100)/100,isCagr:p,startDate:I.date,endDate:o.date,startNav:I.nav,endNav:o.nav,elapsedDays:m}}const i=n[0],u=V(o.date,i.date);if(u>0){const d=u>365.25;let c;if(d){const I=o.nav/i.nav;c=(Math.pow(I,Be/u)-1)*100}else c=(o.nav-i.nav)/i.nav*100;s.ALL={available:!0,returnPercent:Math.round(c*100)/100,isCagr:d,startDate:i.date,endDate:o.date,startNav:i.nav,endNav:o.nav,elapsedDays:u,isAvailablePeriodOnly:!0}}return s}function Nn(e=[]){const t=te(e);if(t.length<2)return{mddPercent:0,peakDate:null,peakNav:null,troughDate:null,troughNav:null};let n=t[0].nav,r=t[0].date,a=0,s=r,o=n,i=t[0].date,u=t[0].nav;for(let d=1;d<t.length;d++){const c=t[d];if(c.nav>n)n=c.nav,r=c.date;else{const I=(c.nav-n)/n*100;I<a&&(a=I,s=r,o=n,i=c.date,u=c.nav)}}return{mddPercent:Math.round(a*100)/100,peakDate:s,peakNav:o,troughDate:i,troughNav:u}}function wn(e=[]){const t=te(e);if(t.length<20)return{available:!1,volatilityPercent:null,sampleCount:t.length,reason:"MIN_20_OBSERVATIONS_REQUIRED"};const n=[];for(let i=1;i<t.length;i++){const u=t[i-1],d=t[i],c=V(d.date,u.date);c>0&&c<=4&&n.push((d.nav-u.nav)/u.nav)}if(n.length<15)return{available:!1,volatilityPercent:null,sampleCount:n.length,reason:"INSUFFICIENT_QUALIFIED_TRADING_PAIRS"};const r=n.reduce((i,u)=>i+u,0)/n.length,a=n.reduce((i,u)=>i+Math.pow(u-r,2),0)/(n.length-1),o=Math.sqrt(a)*Math.sqrt(252)*100;return{available:!0,volatilityPercent:Math.round(o*100)/100,sampleCount:n.length}}function hn(e,t){const n=Object.keys(e);if(n.length===0)return{alignedDates:[],seriesByScheme:{}};const r={};for(const i of n)r[i]=te(e[i]).filter(u=>u.date>=t);const a=n.map(i=>new Set(r[i].map(u=>u.date))),s=Array.from(a[0]).filter(i=>a.every(u=>u.has(i)));s.sort();const o={};for(const i of n){const u=new Map(r[i].map(c=>[c.date,c.nav])),d=u.get(s[0]);if(!d){o[i]=[];continue}o[i]=s.map(c=>{const I=u.get(c);return{date:c,nav:I,normalized:Math.round(I/d*1e4)/100}})}return{alignedDates:s,seriesByScheme:o}}function Cn(e=Date.now(),t=14){const n=Number.isFinite(t)?Math.max(1,Math.min(30,Math.trunc(t))):14,r=e+198e5;return{windowStart:new Date(r-(n-1)*864e5).toISOString().slice(0,10),windowEnd:new Date(r).toISOString().slice(0,10)}}const Ft=Object.freeze({INR:"Indian rupee",OMR:"Omani rial",USD:"US dollar",EUR:"Euro",GBP:"British pound",AED:"UAE dirham",SAR:"Saudi riyal",QAR:"Qatari riyal",KWD:"Kuwaiti dinar",BHD:"Bahraini dinar",SGD:"Singapore dollar",JPY:"Japanese yen",CNY:"Chinese yuan",CHF:"Swiss franc",AUD:"Australian dollar",CAD:"Canadian dollar"}),Ht=["XAU","XAG","XPT"],k=Object.freeze([...Object.keys(Ft).filter(e=>e!=="USD"),...Ht]),Rn=Object.freeze(["OMR/INR","USD/INR","EUR/INR","GBP/INR"]),jt=["INR","OMR"],$e=45,Kt=.384497,xt=e=>"https://api.frankfurter.dev/v2/rates?base=USD&quotes="+k.join(",")+"&from="+Mt(e,$e),Gt="https://open.er-api.com/v6/latest/USD",he="https://latest.currency-api.pages.dev/v1/currencies/usd.json",Yt=e=>[0,6].includes(new Date(e+"T00:00:00Z").getUTCDay());function Ze(e){const t=[...e.keys()].sort(),n=t.filter(o=>!Yt(o)),r=(n.length?n:t).slice(-$e),a={};for(const o of k)a[o]=r.map(i=>e.get(i)[o]??null);const s={dates:r,rates:a};for(const o of jt)if(!M(s,"USD",o))throw new Error("sent no "+o+" rate");return s}function zt(e){if(!Array.isArray(e)||!e.length)throw new Error("sent no rates");const t=new Map;for(const n of e)n?.base!=="USD"||!k.includes(n.quote)||!ee(n.date)||!g(n.rate)||(t.has(n.date)||t.set(n.date,{}),t.get(n.date)[n.quote]=n.rate);if(!t.size)throw new Error("sent no usable rates");return Ze(t)}function Qe(e,t,n){const r=new Map;return e?.dates?.forEach((a,s)=>r.set(a,Object.fromEntries(k.map(o=>[o,e.rates[o]?.[s]]).filter(([,o])=>g(o))))),r.set(t,{...r.get(t),...n}),Ze(r)}function Vt(e,t){if(e?.result!=="success"||e.base_code!=="USD")throw new Error("sent an unexpected reply");const n=new Date(e.time_last_update_unix*1e3).toISOString().slice(0,10),r=Object.fromEntries(k.filter(a=>g(e.rates?.[a])).map(a=>[a,e.rates[a]]));return Qe(t,n,r)}function Wt(e,t){if(!ee(e?.date)||typeof e.usd!="object")throw new Error("sent an unexpected reply");const n=Object.fromEntries(k.map(r=>[r,e.usd[r.toLowerCase()]]).filter(([,r])=>g(r)));return Qe(t,e.date,n)}function ne(e,t,n){if(!e?.dates)return[];const r=o=>o==="USD"?null:e.rates[o]??[],a=r(t),s=r(n);return e.dates.map((o,i)=>{const u=a?a[i]:1,d=s?s[i]:1;return g(u)&&g(d)?{date:o,rate:d/u}:null}).filter(Boolean)}const M=(e,t,n)=>ne(e,t,n).at(-1)?.rate??null;function Dn(e,t){const[n,r]=String(t).split("/"),a=ne(e,n,r).slice(-23),s=a.at(-1),o=a.at(-2);if(!s)return null;const i=a.map(u=>u.rate);return{pair:t,base:n,quote:r,rate:s.rate,date:s.date,change:o?s.rate/o.rate-1:null,low:Math.min(...i),high:Math.max(...i),points:i,dates:a.map(u=>u.date)}}const ve=e=>Date.parse(e.dates.at(-1)+"T00:00:00Z");function Sn(e,{held:t}={}){const n=M(e,"USD","INR"),r=M(e,"USD","OMR");if(n<50||n>200)throw new Error("sent an impossible rupee rate");if(Math.abs(r/Kt-1)>.015)throw new Error("sent an impossible rial rate");if(!t)return;const a=Math.max(1,(ve(e)-ve(t))/864e5),s=Math.min(.25,.04+.01*a);for(const o of["INR","EUR","GBP"]){const i=M(e,"USD",o),u=M(t,"USD",o);if(i&&u&&Math.abs(i/u-1)>s)throw new W(`${o} moved ${Math.round(Math.abs(i/u-1)*100)}%, not confirmed`)}}function Ln(e,t){return["INR","OMR","EUR","GBP"].every(n=>{const r=M(e,"USD",n),a=M(t,"USD",n);return!r||!a||Math.abs(r/a-1)<=.02})}const bn=Object.freeze({frankfurter:{id:"frankfurter",label:"Frankfurter",load:async({signal:e,now:t})=>zt(await v("frankfurter",xt(t),e))},erApi:{id:"er-api",label:"ExchangeRate-API",load:async({signal:e,held:t})=>Vt(await v("er-api",Gt,e),t)},currencyApi:{id:"currency-api-pages",label:"Currency API",load:async({signal:e,held:t})=>Wt(await v("currency-api-pages",he,e),t)}}),ue=31.1034768,Jt=453.59237,Ne=Object.freeze({XAU:{name:"Gold 24K",quoted:ue,quotedUnit:"oz",per:1,unit:"g",min:500,max:2e4},XAG:{name:"Silver",quoted:ue,quotedUnit:"oz",per:1e3,unit:"kg",min:5,max:500},XPT:{name:"Platinum",quoted:ue,quotedUnit:"oz",per:1,unit:"g",min:200,max:1e4},HG:{name:"Copper",quoted:Jt,quotedUnit:"lb",per:1e3,unit:"kg",min:1,max:50}});function Xt(e,t){const n=Date.parse(e?.updatedAt);if(e?.symbol!==t||e.currency!=="USD"||!g(e.price)||!Number.isFinite(n))throw new Error("sent an unexpected reply");return{symbol:t,usd:e.price,at:n,daily:!1}}function qt(e,t){const n=e?.usd?.[t.toLowerCase()];if(!ee(e?.date)||!g(n))throw new Error("has no price for this metal");return{symbol:t,usd:1/n,at:Date.parse(e.date+"T00:00:00Z"),daily:!0}}function Tn(e,{held:t,peek:n}){const r=Ne[e.symbol];if(e.usd<r.min||e.usd>r.max)throw new Error("sent an impossible price");const a=ne(n?.("rates"),e.symbol,"USD").at(-1)?.rate;if(a&&Math.abs(e.usd/a-1)>.12)throw new W("is far from the daily price");if(t&&!a){const s=Math.max(1,(e.at-t.at)/864e5);if(Math.abs(e.usd/t.usd-1)>Math.min(.4,.1+.02*s))throw new W("jumped, not confirmed")}}const gn=(e,t)=>Math.abs(e.usd/t.usd-1)<=.05;function _n(e,t,n,r=Ne[e?.symbol]?.per,a=1){if(!e)return null;const s=n==="USD"?1:M(t,"USD",n);return s?e.usd/Ne[e.symbol].quoted*r*a*s:null}function $t(e){if(!ee(e?.date))throw new Error("sent an unexpected reply");const t={};for(const n of["XAU","XAG","XPT"]){const r=e.usd?.[n.toLowerCase()];g(r)&&(t[n]=1/r)}if(!t.XAU)throw new Error("sent no gold price");return{date:e.date,usd:t}}function yn(e,t){const n=t?.usd?.[e?.symbol];return n&&t.date===Je(e.at)?e.usd/n-1:null}function Mn(e,t,n="INR"){const r=ne(t,e?.symbol,n).slice(-23).map(s=>s.rate),a=M(t,"USD",n);return e&&a&&r.length?[...r.slice(0,-1),e.usd*a]:r}const Pn={id:"currency-api-pages",label:"Currency API",load:async({signal:e})=>$t(await v("currency-api-pages",he,e))},Bn=e=>[{id:"gold-api",label:"Gold API",load:async({signal:t})=>Xt(await v("gold-api","https://api.gold-api.com/price/"+e,t,4096),e)},...e==="HG"?[]:[{id:"currency-api-pages",label:"Currency API",load:async({signal:t})=>qt(await v("currency-api-pages",he,t),e)}]],Ce=330*6e4,Re=864e5,De=6e4,U=555,de=930,we=940,fe=540,Ue=Object.freeze({"12-25":"Christmas","01-26":"Republic Day","05-01":"Maharashtra Day","10-02":"Gandhi Jayanti","04-14":"Ambedkar Jayanti","08-15":"Independence Day","2027-03-10":"Eid al-Fitr","2027-03-22":"Holi","2027-03-26":"Good Friday","2027-04-15":"Ram Navami","2027-04-19":"Mahavir Jayanti","2027-05-17":"Bakri Eid","2027-06-16":"Muharram","2027-10-29":"Diwali"}),re=e=>new Date(e+Ce).toISOString().slice(0,10),Zt=e=>Math.floor((e+Ce)%Re/De),y=(e,t)=>Date.parse(e+"T00:00:00Z")-Ce+t*De,G=(e,t)=>new Date(Date.parse(e+"T00:00:00Z")+t*Re).toISOString().slice(0,10),Se=e=>new Date(e+"T00:00:00Z").getUTCDay(),Qt=e=>!!ke[e];function Q(e,t=[]){const n=Se(e);return n===0||n===6?!1:!(Fe[e.slice(0,4)]??[]).includes(e)&&!t.includes(e)}function vn(e,t=1){const n=re(e);return Object.values(Fe).flat().filter(r=>r>=n).sort().slice(0,t).map(r=>({date:r,name:Ue[r]??Ue[r.slice(5)]??"Market holiday"}))}const en=["Sun","Mon","Tue","Wed","Thu","Fri","Sat"];function Un(e){const[t,n]=e.split("-").map(Number);let r=new Date(Date.UTC(t,n,0)).toISOString().slice(0,10);for(;Se(r)!==2;)r=G(r,-1);for(;!Q(r);)r=G(r,-1);return r}function tn(e,t=[]){const n=re(e),r=Zt(e),a=Number(n.slice(0,4)),s=Qt(a),o=ct({now:new Date(e),tradingHolidays:t}),i=ke[a]?.exceptionalSessionDates?.includes(n)??!1,u=Q(n,t),d={calendarKnown:s,date:n,special:i,reason:o.reason};if(u&&r>=U&&r<de)return{...d,open:!0,phase:"open",text:"NSE open until 15:30 IST",changesAt:y(n,de)};if(u&&r>=de&&r<we)return{...d,open:!1,phase:"auction",text:"NSE closing auction until 15:40 IST",changesAt:y(n,we)};if(u&&r>=fe&&r<U)return{...d,open:!1,phase:"preopen",text:"NSE pre-open. Trading starts 09:15 IST",changesAt:y(n,U)};let c=u&&r<U?n:G(n,1);for(;!Q(c,t);)c=G(c,1);const I=c===n?"today":en[Se(c)]+" "+Number(c.slice(8));return{...d,open:!1,phase:"closed",nextOpenDate:c,text:`${i?"Special Diwali session today, see NSE for the time. ":""}NSE closed. Opens ${I} 09:15 IST`,changesAt:y(c===n?n:c,fe)}}function kn(e,t,n=[]){const r=tn(t,n);if(r.open)return e+5*De;const a=re(t);if(r.phase==="preopen"||r.nextOpenDate===a)return y(a,U);if(Q(a,n)){const s=[we+5,1110].map(o=>y(a,o));for(const o of s)if(e<o)return o}return y(r.nextOpenDate,U)}const nn=[189,305,605,845,1085,1265];function Fn(e){const t=re(e);for(const n of[t,G(t,1)])for(const r of nn){const a=y(n,r);if(a>e)return a}return e+Re}const rn=`
RELIANCE|Reliance Industries|RIL
TCS|Tata Consultancy Services|TCS
HDFCBANK|HDFC Bank
ICICIBANK|ICICI Bank
INFY|Infosys
SBIN|State Bank of India|SBI
BHARTIARTL|Bharti Airtel|Airtel
ITC|ITC
LT|Larsen & Toubro|L&T
HINDUNILVR|Hindustan Unilever|HUL
KOTAKBANK|Kotak Mahindra Bank|Kotak Bank
AXISBANK|Axis Bank
BAJFINANCE|Bajaj Finance
BAJAJFINSV|Bajaj Finserv
MARUTI|Maruti Suzuki|Maruti
M&M|Mahindra & Mahindra|M&M
SUNPHARMA|Sun Pharmaceutical|Sun Pharma
TITAN|Titan Company|Titan
ASIANPAINT|Asian Paints
ULTRACEMCO|UltraTech Cement|UltraTech
NESTLEIND|Nestle India|Nestle
HCLTECH|HCL Technologies|HCLTech
WIPRO|Wipro
TECHM|Tech Mahindra
NTPC|NTPC
POWERGRID|Power Grid Corporation|Power Grid
ONGC|Oil and Natural Gas Corporation|ONGC
COALINDIA|Coal India
TATASTEEL|Tata Steel
JSWSTEEL|JSW Steel
HINDALCO|Hindalco Industries|Hindalco
ADANIENT|Adani Enterprises
ADANIPORTS|Adani Ports
ADANIGREEN|Adani Green Energy|Adani Green
ADANIPOWER|Adani Power
ADANIENSOL|Adani Energy Solutions
ATGL|Adani Total Gas
AMBUJACEM|Ambuja Cements|Ambuja
ACC|ACC
GRASIM|Grasim Industries|Grasim
DRREDDY|Dr Reddy's Laboratories|Dr Reddy's
CIPLA|Cipla
DIVISLAB|Divi's Laboratories|Divi's Labs
APOLLOHOSP|Apollo Hospitals
MAXHEALTH|Max Healthcare
FORTIS|Fortis Healthcare|Fortis
BAJAJ-AUTO|Bajaj Auto
HEROMOTOCO|Hero MotoCorp
EICHERMOT|Eicher Motors|Royal Enfield
TVSMOTOR|TVS Motor
ASHOKLEY|Ashok Leyland
INDUSINDBK|IndusInd Bank
SBILIFE|SBI Life Insurance|SBI Life
HDFCLIFE|HDFC Life Insurance|HDFC Life
ICICILIFE|ICICI Life Insurance|ICICI Prudential Life, ICICI Life
ICICIAMC|ICICI Prudential AMC
ICICIGI|ICICI Lombard
LICI|Life Insurance Corporation|LIC
BRITANNIA|Britannia Industries|Britannia
TATACONSUM|Tata Consumer Products|Tata Consumer
DABUR|Dabur India|Dabur
MARICO|Marico
GODREJCP|Godrej Consumer Products
COLPAL|Colgate-Palmolive India|Colgate
PIDILITIND|Pidilite Industries|Pidilite
BERGEPAINT|Berger Paints
HAVELLS|Havells India|Havells
VOLTAS|Voltas
DMART|Avenue Supermarts|DMart
TRENT|Trent
ETERNAL|Eternal (Zomato)|Zomato, Blinkit
SWIGGY|Swiggy
PAYTM|One97 Communications|Paytm
NYKAA|FSN E-Commerce|Nykaa
POLICYBZR|PB Fintech|Policybazaar
JIOFIN|Jio Financial Services|Jio Financial
INDIGO|InterGlobe Aviation|IndiGo
IRCTC|Indian Railway Catering and Tourism|IRCTC
IRFC|Indian Railway Finance|IRFC
RVNL|Rail Vikas Nigam|RVNL
IRCON|Ircon International|Ircon
HAL|Hindustan Aeronautics|HAL
BEL|Bharat Electronics|BEL
BDL|Bharat Dynamics
MAZDOCK|Mazagon Dock Shipbuilders|Mazagon Dock
COCHINSHIP|Cochin Shipyard
BHEL|Bharat Heavy Electricals|BHEL
SIEMENS|Siemens
ABB|ABB India|ABB
CUMMINSIND|Cummins India
CGPOWER|CG Power
SUZLON|Suzlon Energy|Suzlon
TATAPOWER|Tata Power
JSWENERGY|JSW Energy
NHPC|NHPC
SJVN|SJVN
TORNTPOWER|Torrent Power
IREDA|Indian Renewable Energy Development Agency|IREDA
PFC|Power Finance Corporation|PFC
RECLTD|REC|REC
IOC|Indian Oil Corporation|Indian Oil, IOC
BPCL|Bharat Petroleum|BPCL
HINDPETRO|Hindustan Petroleum|HPCL
GAIL|GAIL India|GAIL
PETRONET|Petronet LNG
IGL|Indraprastha Gas
MGL|Mahanagar Gas
OIL|Oil India
VEDL|Vedanta
HINDZINC|Hindustan Zinc
NMDC|NMDC
SAIL|Steel Authority of India|SAIL
JINDALSTEL|Jindal Steel
NATIONALUM|National Aluminium|Nalco
HINDCOPPER|Hindustan Copper
DLF|DLF
GODREJPROP|Godrej Properties
OBEROIRLTY|Oberoi Realty
PRESTIGE|Prestige Estates
LODHA|Lodha Developers|Macrotech, Lodha
PHOENIXLTD|Phoenix Mills
BANKBARODA|Bank of Baroda
PNB|Punjab National Bank|PNB
CANBK|Canara Bank
UNIONBANK|Union Bank of India|Union Bank
INDIANB|Indian Bank
BANKINDIA|Bank of India
MAHABANK|Bank of Maharashtra
YESBANK|Yes Bank
IDFCFIRSTB|IDFC First Bank
FEDERALBNK|Federal Bank
AUBANK|AU Small Finance Bank|AU Bank
BANDHANBNK|Bandhan Bank
RBLBANK|RBL Bank
CUB|City Union Bank
CHOLAFIN|Cholamandalam Investment|Cholamandalam
SHRIRAMFIN|Shriram Finance
MUTHOOTFIN|Muthoot Finance
MANAPPURAM|Manappuram Finance
LICHSGFIN|LIC Housing Finance
M&MFIN|Mahindra & Mahindra Financial Services|Mahindra Finance
BAJAJHFL|Bajaj Housing Finance
SBICARD|SBI Cards|SBI Card
HDFCAMC|HDFC Asset Management|HDFC AMC
NAM-INDIA|Nippon Life India Asset Management|Nippon AMC
BSE|BSE Ltd
MCX|Multi Commodity Exchange|MCX
CDSL|Central Depository Services|CDSL
CAMS|Computer Age Management Services|CAMS
KFINTECH|KFin Technologies|KFin
ANGELONE|Angel One
MOTILALOFS|Motilal Oswal Financial Services
LTM|LTM (LTIMindtree)|LTIMindtree
PERSISTENT|Persistent Systems|Persistent
COFORGE|Coforge
MPHASIS|Mphasis
OFSS|Oracle Financial Services
TATAELXSI|Tata Elxsi
KPITTECH|KPIT Technologies|KPIT
LTTS|L&T Technology Services
CYIENT|Cyient
TATATECH|Tata Technologies
NAUKRI|Info Edge|Naukri
LUPIN|Lupin
AUROPHARMA|Aurobindo Pharma
TORNTPHARM|Torrent Pharmaceuticals|Torrent Pharma
ZYDUSLIFE|Zydus Lifesciences|Zydus
MANKIND|Mankind Pharma
ALKEM|Alkem Laboratories|Alkem
BIOCON|Biocon
GLENMARK|Glenmark Pharmaceuticals|Glenmark
LAURUSLABS|Laurus Labs
SYNGENE|Syngene International|Syngene
LALPATHLAB|Dr Lal PathLabs
MOTHERSON|Samvardhana Motherson|Motherson
BOSCHLTD|Bosch
BHARATFORG|Bharat Forge
MRF|MRF
APOLLOTYRE|Apollo Tyres
BALKRISIND|Balkrishna Industries
EXIDEIND|Exide Industries|Exide
ARE&M|Amara Raja Energy & Mobility|Amara Raja
SONACOMS|Sona BLW Precision|Sona Comstar
ESCORTS|Escorts Kubota
TMPV|Tata Motors Passenger Vehicles|Tata Motors
TMCV|Tata Motors (commercial vehicles)|Tata Motors
OLAELEC|Ola Electric
HYUNDAI|Hyundai Motor India|Hyundai
SHREECEM|Shree Cement
DALBHARAT|Dalmia Bharat
JKCEMENT|JK Cement
RAMCOCEM|Ramco Cements
SRF|SRF
PIIND|PI Industries
UPL|UPL
COROMANDEL|Coromandel International
CHAMBLFERT|Chambal Fertilisers
DEEPAKNTR|Deepak Nitrite
TATACHEM|Tata Chemicals
AARTIIND|Aarti Industries
SOLARINDS|Solar Industries
VBL|Varun Beverages
UNITDSPR|United Spirits
UBL|United Breweries
RADICO|Radico Khaitan
PATANJALI|Patanjali Foods|Patanjali
JUBLFOOD|Jubilant FoodWorks
INDHOTEL|Indian Hotels|Taj Hotels
ITCHOTELS|ITC Hotels
PAGEIND|Page Industries
KALYANKJIL|Kalyan Jewellers
DIXON|Dixon Technologies|Dixon
POLYCAB|Polycab India|Polycab
KEI|KEI Industries
CROMPTON|Crompton Greaves Consumer
BLUESTARCO|Blue Star
KAYNES|Kaynes Technology|Kaynes
SUPREMEIND|Supreme Industries
ASTRAL|Astral
APLAPOLLO|APL Apollo Tubes
CONCOR|Container Corporation of India|Concor
DELHIVERY|Delhivery
GMRAIRPORT|GMR Airports
IDEA|Vodafone Idea|Vi
INDUSTOWER|Indus Towers
TATACOMM|Tata Communications
HFCL|HFCL
ZEEL|Zee Entertainment|Zee
SUNTV|Sun TV Network|Sun TV
PVRINOX|PVR INOX|PVR
HUDCO|Housing and Urban Development Corporation|HUDCO
NBCC|NBCC India|NBCC
WAAREEENER|Waaree Energies|Waaree
PREMIERENE|Premier Energies
NTPCGREEN|NTPC Green Energy|NTPC Green
TATAINVEST|Tata Investment Corporation
GROWW|Groww (Billionbrains)|Groww
LENSKART|Lenskart
MEESHO|Meesho
`,et=Object.freeze(rn.trim().split(`
`).map(e=>{const[t,n,r=""]=e.split("|");return Object.freeze({symbol:t,name:n,words:r.split(",").map(a=>a.trim()).filter(Boolean)})})),tt=new Map(et.map(e=>[e.symbol,e])),Hn=e=>tt.get(e)?.name??null,jn=e=>{const t=tt.get(e);return t?[t.name.replace(/\s*\(.*\)$/,""),...t.words]:[]},Ee=e=>e.toLowerCase().replace(/[^a-z0-9&]+/g," ").trim();function Kn(e,t=8){const n=Ee(e);if(!n)return[];const r=a=>{const s=Ee(a.symbol),o=[a.name,...a.words].map(Ee);return s===n||o.includes(n)?0:s.startsWith(n)?1:o.some(i=>i.startsWith(n))?2:o.some(i=>i.includes(" "+n))?3:9};return et.map(a=>({row:a,rank:r(a)})).filter(a=>a.rank<9).sort((a,s)=>a.rank-s.rank||a.row.name.length-s.row.name.length).slice(0,t).map(a=>a.row)}export{ln as $,yn as A,_n as B,An as C,Re as D,vn as E,J as F,Z as G,X as H,Ce as I,q as J,$ as K,Y as L,Ne as M,ze as N,Cn as O,x as P,Pe as Q,bn as R,ht as S,Lt as T,un as U,fn as V,En as W,_t as X,Ae as Y,pe as Z,Oe as _,v as a,dn as a0,kn as a1,pn as a2,Rn as a3,Xe as a4,Ft as a5,Kn as a6,Hn as a7,hn as a8,kt as a9,Nn as aa,wn as ab,M as ac,Qt as ad,Un as ae,In as b,On as c,Mt as d,jn as e,Pn as f,mn as g,Sn as h,ee as i,ve as j,Tn as k,Bn as l,gn as m,Fn as n,cn as o,g as p,pt as q,Ln as r,te as s,re as t,Je as u,Ke as v,tn as w,Me as x,Dn as y,Mn as z};
