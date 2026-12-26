import{j as r}from"./index-BqJENCrk.js";import"./vendor-react-CFl97r0i.js";const n=({active:t=!1,color:e="var(--accent-primary)",style:i={}})=>t?r.jsxs("div",{style:{position:"relative",height:"2px",width:"100%",overflow:"hidden",backgroundColor:"rgba(255,255,255,0.1)",...i},children:[r.jsx("div",{className:"progress-bar-shim",style:{position:"absolute",top:0,left:0,bottom:0,width:"100%",background:`linear-gradient(90deg, transparent, ${e}, transparent)`,transform:"translateX(-100%)",animation:"shim-infinite 1.5s infinite linear"}}),r.jsx("style",{children:`
                @keyframes shim-infinite {
                    0% { transform: translateX(-100%); }
                    100% { transform: translateX(100%); }
                }
            `})]}):null;export{n as P};
