import{a as xu}from"./chunk-WOT6VMZA.js";function up(t,e,n){let i=s=>n&&s[n]&&!(n==="anchor"?s.prefix:s.anchor)?-1:s.prefix?2:s.anchor?1:0;return t.map((s,r)=>({...s,index:r})).sort((s,r)=>i(s)-i(r)||s.index-r.index).slice(0,Math.max(0,t.length-Math.max(0,e))).map(s=>s.position)}function pv(t,e,n){if(t===0)return e;let i=Math.min(t,e??t);return n!==void 0&&n<=i&&Math.floor(Math.log2(n))===Math.floor(Math.log2(i))?n:i}function cp(t){if(t.shared===0||t.shared<=t.framing)return{prefix:t.declared};let e=t.previousShared!==void 0&&Math.floor(Math.log2(t.previousShared))===Math.floor(Math.log2(t.shared)),n=e?Math.min(t.shared,t.previousShared):t.shared;if(t.natural!==void 0&&t.shared<t.natural&&!e)return{prefix:t.declared,previousShared:t.shared};let i=pv(t.shared,t.declared,t.retained);return{prefix:i===void 0?void 0:Math.min(i,n),previousShared:n}}var ki=typeof ArrayBuffer.prototype.transfer=="function",vu=new WeakSet;function Rr(t){let e=t;e.byteLength&&e.transfer?.(0)}function dv(t){if(!ki||t.kind==="config")return;let e=new Set,n=i=>{if(!(!i||typeof i!="object"||ArrayBuffer.isView(i))){if("quants"in i&&"scales"in i){let s=i;if(s.raw)return;for(let r of[s.quants,s.scales,s.zeros])!r||r.byteOffset||r.byteLength!==r.buffer.byteLength||vu.has(r.buffer)||e.add(r.buffer);return}for(let s of Object.values(i))n(s)}};n(t);for(let i of e)Rr(i)}async function*lp(t){for await(let e of t)try{yield e}finally{dv(e)}}function bn(t){return{size:t.size,read:async(e,n)=>{if(e<0||e+n>t.size)throw new RangeError(`read of ${n} bytes at ${e} is outside the blob (${t.size} bytes)`);return new Uint8Array(await t.slice(e,e+n).arrayBuffer())}}}var Pr=new WeakMap;function qr(t,e,n){return Pr.set(t,{handle:e,folder:n}),t}async function Cr(t,e={}){let n=typeof globalThis.WorkerGlobalScope<"u";if(n&&e.reader&&typeof Worker<"u"){let o=await gv(t).catch(()=>null);if(o)return o}let i=[],s=new yu;return{sources:await Promise.all(t.map(async o=>{let a=Pr.get(o)?.handle;if(n&&a?.createSyncAccessHandle)try{let u=await a.createSyncAccessHandle();return i.push(u),wv(u,s)}catch{}return bn(o)})),close:async()=>{s.clear();for(let o of i.splice(0))try{o.close()}catch{}}}}async function hp(t,e){let n=await Cr([t]),i=!1,s=async()=>{let r=Pr.get(t)?.handle;return r?r.getFile().catch(()=>t):t};return{source:{size:t.size,recycle:r=>n?.sources[0].recycle?.(r),read:async(r,o)=>{for(let a=0;a<2;a++){let u=n;if(!u)break;try{return await u.sources[0].read(r,o)}catch(c){if(c instanceof RangeError)throw c;if(n!==u)continue;e?.(c),n=null,await u.close(),i||(n=await Cr([t]).catch(()=>null)),i&&n&&(await n.close(),n=null)}}try{return await bn(await s()).read(r,o)}catch(a){throw a instanceof RangeError?a:new Error(`The model's stored file can no longer be read (${a instanceof Error?a.message:String(a)}): load the model again.`,{cause:a})}}},close:async()=>{i=!0;let r=n;n=null,await r?.close()}}}var mv=`
const files = []
// Buffers sent back for reuse, by length, up to 64 MiB (see BufferPool).
const free = new Map()
let held = 0
onmessage = async ({ data }) => {
  const { id } = data
  try {
    if (data.type === "open") {
      const root = await navigator.storage.getDirectory()
      const sizes = []
      for (const path of data.paths) {
        if (!path) { files.push(null); sizes.push(-1); continue }
        let folder = root
        for (const name of path.slice(0, -1)) folder = await folder.getDirectoryHandle(name)
        try {
          const access = await (await folder.getFileHandle(path[path.length - 1])).createSyncAccessHandle()
          files.push(access)
          sizes.push(access.getSize())
        } catch {
          files.push(null)
          sizes.push(-1)
        }
      }
      postMessage({ id, sizes })
    } else if (data.type === "recycle") {
      if (held + data.buffer.byteLength > 64 * 1048576) return
      held += data.buffer.byteLength
      const list = free.get(data.buffer.byteLength) || []
      list.push(data.buffer)
      free.set(data.buffer.byteLength, list)
      return
    } else if (data.type === "read") {
      const reused = free.get(data.length)?.pop()
      if (reused) held -= reused.byteLength
      const bytes = reused ? new Uint8Array(reused) : new Uint8Array(data.length)
      const read = files[data.file].read(bytes, { at: data.offset })
      if (read !== data.length) throw new Error("read " + read + " of " + data.length + " bytes at " + data.offset)
      postMessage({ id, bytes }, [bytes.buffer])
    } else if (data.type === "close") {
      for (const access of files.splice(0)) if (access) access.close()
      free.clear()
      held = 0
      postMessage({ id })
    }
  } catch (error) {
    postMessage({ id, error: String((error && error.message) || error) })
  }
}
`;async function gv(t){let e=URL.createObjectURL(new Blob([mv],{type:"text/javascript"})),n;try{n=new Worker(e)}finally{URL.revokeObjectURL(e)}let i=new Map,s=0,r=null,o=l=>{r??=l;for(let f of i.values())f.reject(l);i.clear(),n.terminate()};n.onmessage=({data:l})=>{let f=i.get(l.id);f&&(i.delete(l.id),typeof l.error=="string"?f.reject(new Error(l.error)):f.resolve(l))},n.onerror=l=>{l.preventDefault(),o(new Error(`The file reader worker failed: ${l.message||"it couldn't start"}`))};let a=(l,f=[])=>new Promise((p,d)=>{if(r)return d(r);let m=s++;i.set(m,{resolve:p,reject:d}),n.postMessage({...l,id:m},f)}),u=t.map(l=>{let f=Pr.get(l);return f?[...f.folder,f.handle.name]:null}),c;try{c=(await a({type:"open",paths:u})).sizes}catch(l){throw n.terminate(),l}return{sources:t.map((l,f)=>{let p=c[f];return p<0?bn(l):{size:p,recycle:d=>{r||n.postMessage({type:"recycle",buffer:d},[d])},read:async(d,m)=>{if(d<0||d+m>p)throw new RangeError(`read of ${m} bytes at ${d} is outside the file (${p} bytes)`);return(await a({type:"read",file:f,offset:d,length:m})).bytes}}}),reader:!0,close:async()=>{try{await a({type:"close"})}catch{}n.terminate()}}}var yu=class{most;free=new Map;held=0;constructor(e=64<<20){this.most=e}take(e){let n=this.free.get(e)?.pop();return n?(this.held-=e,new Uint8Array(n)):new Uint8Array(e)}give(e){if(this.held+e.byteLength>this.most)return;let n=this.free.get(e.byteLength)??[];n.push(e),this.free.set(e.byteLength,n),this.held+=e.byteLength}clear(){this.free.clear(),this.held=0}};function wv(t,e){let n=t.getSize();return{size:n,recycle:i=>e.give(i),read:async(i,s)=>{if(i<0||i+s>n)throw new RangeError(`read of ${s} bytes at ${i} is outside the file (${n} bytes)`);let r=e.take(s),o=t.read(r,{at:i});if(o!==s)throw new Error(`read ${o} of ${s} bytes at ${i}`);return r}}}var bu={UINT8:0,INT8:1,UINT16:2,INT16:3,UINT32:4,INT32:5,FLOAT32:6,BOOL:7,STRING:8,ARRAY:9,UINT64:10,INT64:11,FLOAT64:12},ge={F32:0,F16:1,Q4_0:2,Q4_1:3,Q5_0:6,Q5_1:7,Q8_0:8,Q8_1:9,Q2_K:10,Q3_K:11,Q4_K:12,Q5_K:13,Q6_K:14,Q8_K:15,I8:24,I16:25,I32:26,I64:27,F64:28,BF16:30},xv={0:[1,4],1:[1,2],2:[32,18],3:[32,20],6:[32,22],7:[32,24],8:[32,34],9:[32,36],10:[256,84],11:[256,110],12:[256,144],13:[256,176],14:[256,210],15:[256,292],24:[1,1],25:[1,2],26:[1,4],27:[1,8],28:[1,8],30:[1,2]},fp={0:1,1:1,2:2,3:2,4:4,5:4,6:4,7:1,10:8,11:8,12:8},pp=new TextDecoder,ku=class{source;chunkSize;buf=new Uint8Array(0);view=new DataView(this.buf.buffer);start=0;pos;constructor(e,n,i=0){this.source=e,this.chunkSize=n,this.pos=i}has(e){return this.pos>=this.start&&this.pos+e<=this.start+this.buf.length}async fill(e){if(this.has(e))return;let n=Math.min(Math.max(e,this.chunkSize),this.source.size-this.pos);if(n<e)throw new Error(`GGUF: unexpected end of file at ${this.pos}`);this.buf=await this.source.read(this.pos,n),this.view=new DataView(this.buf.buffer,this.buf.byteOffset,this.buf.byteLength),this.start=this.pos}at(e){let n=this.pos-this.start;return this.pos+=e,n}u8(){return this.view.getUint8(this.at(1))}u32(){return this.view.getUint32(this.at(4),!0)}u64(){let e=this.at(8),n=this.view.getUint32(e+4,!0);if(n>=2097152)throw new Error("GGUF: 64-bit value beyond 2^53");return n*2**32+this.view.getUint32(e,!0)}scalar(e){let n=this.view;switch(e){case 0:return n.getUint8(this.at(1));case 1:return n.getInt8(this.at(1));case 2:return n.getUint16(this.at(2),!0);case 3:return n.getInt16(this.at(2),!0);case 4:return n.getUint32(this.at(4),!0);case 5:return n.getInt32(this.at(4),!0);case 6:return n.getFloat32(this.at(4),!0);case 7:return n.getUint8(this.at(1))!==0;case 10:return this.u64();case 11:return Number(n.getBigInt64(this.at(8),!0));case 12:return n.getFloat64(this.at(8),!0);default:throw new Error(`GGUF: unknown value type ${e}`)}}bytes(e){let n=this.at(e);return this.buf.subarray(n,n+e)}skip(e){this.pos+=e}async string(){this.has(8)||await this.fill(8);let e=this.u64();return this.has(e)||await this.fill(e),pp.decode(this.bytes(e))}};async function dp(t,e,n){if(e===bu.STRING)return t.string();if(e!==bu.ARRAY){let a=fp[e];if(a===void 0)throw new Error(`GGUF: unknown value type ${e}`);return t.has(a)||await t.fill(a),t.scalar(e)}t.has(12)||await t.fill(12);let i=t.u32(),s=t.u64(),r=t.pos;if(s>n){if(i===bu.STRING)for(let a=0;a<s;a++)t.has(8)||await t.fill(8),t.skip(t.u64());else{let a=fp[i];if(a===void 0)throw new Error(`GGUF: can't skip an array of type ${i}`);t.skip(s*a)}return{lazy:!0,type:i,length:s,offset:r}}let o=[];for(let a=0;a<s;a++){let u=await dp(t,i,n);if(typeof u=="object")throw new Error("GGUF: nested arrays are not supported");o.push(u)}return o}async function _i(t,e={}){let{maxArrayLength:n=1024,chunkSize:i=2<<20}=e,s=new ku(t,i);if(await s.fill(24),pp.decode(s.bytes(4))!=="GGUF")throw new Error("not a GGUF file");let o=s.u32();if(o!==2&&o!==3)throw new Error(`GGUF version ${o} is not supported`);let a=s.u64(),u=s.u64(),c=new Map;for(let m=0;m<u;m++){let g=await s.string();s.has(4)||await s.fill(4);let w=s.u32();c.set(g,await dp(s,w,n))}let h=[];for(let m=0;m<a;m++){let g=await s.string();s.has(4)||await s.fill(4);let w=s.u32();s.has(w*8+12)||await s.fill(w*8+12);let v=[];for(let y=0;y<w;y++)v.push(s.u64());let x=s.u32(),k=s.u64();h.push({name:g,dims:v,type:x,relative:k})}let l=s.pos,f=Number(c.get("general.alignment")??32),p=Math.ceil(l/f)*f,d=new Map;for(let{name:m,dims:g,type:w,relative:v}of h)d.set(m,{name:m,dims:g,type:w,offset:p+v,byteLength:$i(w,g)});return{version:o,metadata:c,tensors:d,dataOffset:p,headerLength:l}}function $i(t,e){let n=xv[t];if(!n)return Number.NaN;let[i,s]=n,r=1;for(let o=1;o<e.length;o++)r*=e[o];return Math.ceil((e[0]??1)/i)*s*r}function mp(t){let e=t.metadata.get("general.architecture"),n=typeof e=="string"?`${e}.`:"\0",i=[...t.metadata].filter(([u,c])=>u.startsWith(n)&&!u.endsWith(".context_length")&&!(typeof c=="object"&&c!==null&&"lazy"in c)).map(([u,c])=>`${u}=${Array.isArray(c)?c.join(","):String(c)}`).sort(),s=[...t.tensors.values()].map(u=>`${u.name}:${u.dims.join("x")}:${u.type}`).sort(),r=`${String(e)}
${i.join(`
`)}
${s.join(`
`)}`,o=2166136261,a=2538058380;for(let u=0;u<r.length;u++){let c=r.charCodeAt(u);o=Math.imul(o^c,16777619),a=Math.imul(a^c,1540483477),a^=a>>>15}return(o>>>0).toString(16).padStart(8,"0")+(a>>>0).toString(16).padStart(8,"0")}function _u(t,e,n,i){let s=t.K/256,r=new Uint8Array(t.quants.buffer,t.quants.byteOffset,t.quants.byteLength),o=n*s*4*256,a=i&&i.length>=o?i.subarray(0,o):new Uint8Array(o);for(let u=0;u<n;u++)for(let c=0;c<s;c++)for(let h=0;h<4;h++){let l=(((e+u)*s+c)*4+h)*208,f=((u*s+c)*4+h)*256;for(let p=0;p<2;p++)for(let d=0;d<32;d++){let m=r[l+p*64+d],g=r[l+p*64+d+32],w=r[l+128+p*32+d],v=f+p*128+d;a[v]=m&15|(w&3)<<4,a[v+32]=g&15|(w>>2&3)<<4,a[v+64]=m>>4|(w>>4&3)<<4,a[v+96]=g>>4|(w>>6&3)<<4}for(let p=0;p<16;p++)for(let d=0;d<4;d++)a[f+p*16+d]|=(r[l+192+p]>>2*d&3)<<6}return{quants:a}}function Nr(t,e,n,i){return Number.isFinite(e)&&t<=e-n-i}function Si(t,e,n,i){return t>1?t*e*n*i*16:0}function $u(t,e,n,i,s){if(!Number.isFinite(t))return Math.max(s,4*2**20);let r=Math.min(t,t+e-n-i),o=4*2**20,a=i>0&&r>=o?Math.floor(r/o)*o:r;return Math.max(s,a)}var kn=class{decoding;reads=0;ahead=2;layers=1;decodeAt=-1/0;decodeSmooth=0;activeWorkAt=-1/0;submissions=new Float64Array(128);submissionIndex=0;pendingSince=1/0;smoothFrames=0;initial=-1;target=-1;lastFrame=-1/0;healthyFrame=!1;growAfter=0;frameMs=16.7;presentationWindow=0;presentationMax=24;presentationCap=24;presentationBase=-1;presentationSmooth=0;relaxedReadsAllowed=!0;computeFrames=0;recoveryFrames=0;missedTime=0;recentMisses=0;recovery=!1;lastMissAt=-1/0;fastMatrixAt=-1/0;constructor(e=!1){this.decoding=e}reset(e=!1){e&&(this.presentationWindow=this.presentationBase,this.presentationMax=Math.max(this.presentationBase,this.presentationCap),this.presentationSmooth=0,this.relaxedReadsAllowed=!0),this.computeFrames=this.recoveryFrames=this.missedTime=this.recentMisses=0,this.lastMissAt=this.fastMatrixAt=-1/0,this.reads=Math.max(0,this.initial),this.healthyFrame=!1,this.ahead=2,this.layers=this.recovery&&this.decoding?2:1,this.activeWorkAt=this.decodeAt=this.lastFrame=-1/0,this.submissionIndex=0,this.pendingSince=1/0,this.smoothFrames=this.decodeSmooth=0,this.growAfter=0}configure(e,n,i=4){i!==this.presentationBase&&(this.presentationBase=i,this.presentationWindow=i,this.presentationMax=Math.max(i,this.presentationCap)),!(e===this.initial&&n===this.target)&&(this.initial=e,this.target=n,this.reads=Math.max(0,e))}get quotaCollapsed(){return this.initial>0&&this.reads<=this.initial/4}enableRecovery(e){this.recovery=!0,this.reads=e===void 0?Math.max(this.reads,Math.min(this.initial,3*2**25)):Math.min(this.initial,e),this.ahead=Math.max(this.ahead,1),this.decoding&&(this.layers=Math.max(this.layers,2))}heartbeat(e=performance.now(),n=!0,i=this.frameMs){this.setCadence(i),this.lastFrame=e,this.healthyFrame=n}decode(e=performance.now()){this.decodeAt=e}work(e=performance.now()){this.activeWorkAt=e}submitted(e,n){let i=this.submissionIndex++*2%this.submissions.length;this.submissions[i]=e,this.submissions[i+1]=n}waiting(e){this.pendingSince=e}completed(e){this.submitted(this.pendingSince,e),this.pendingSince=1/0}overlaps(e,n){if(this.pendingSince<n)return!0;let i=Math.min(this.submissionIndex*2,this.submissions.length);for(let s=0;s<i;s+=2)if(this.submissions[s]<n&&this.submissions[s+1]>e)return!0;return!1}frame(e,n,i,s=performance.now(),r,o){if(this.initial<=0||this.target<=0||!Number.isFinite(e)||!Number.isFinite(n)||n<4||e<4)return;this.lastFrame=s,this.setCadence(n);let a=r??e,u=this.recovery&&this.decoding,c=u?Math.max(32,n*1.8):n*1.8,h=n*(u?1.12:1.03);if(this.healthyFrame=e<c&&a<=h,e>c||a>h){let l=a*i,f=o??s-l;if(!this.overlaps(f,f+l))return;let p=this.presentationWindow,d=e>c,m=!1;if(d){if(this.recovery){let w=Math.max(0,this.missedTime-(s-this.lastMissAt)*.18);this.missedTime=w+Math.min(e-n,2*n),m=w>0&&this.missedTime>=Math.max(20,2*n)}else this.recentMisses=s-this.lastMissAt<500?this.recentMisses+1:1,m=this.recentMisses>=3;this.lastMissAt=s}(!this.recovery||m||e>100)&&(this.recoveryFrames=0);let g=this.reads>this.initial;g&&(m||e>100)&&(this.reads=this.initial,this.relaxedReadsAllowed=!1),(m||e>100)&&(this.relaxedReadsAllowed=!1),this.presentationMax=Math.max(m||e>100?2:this.presentationBase,Math.min(this.presentationMax,this.presentationWindow-1)),this.presentationWindow=Math.min(this.presentationBase,this.presentationMax),this.presentationSmooth=0,!g&&(e>100||!u&&p<=this.presentationBase&&m&&(!this.recovery||s>=this.growAfter))&&(this.reads=Math.max(Math.min(this.initial,this.recovery&&e<=100?3*2**25:2**25),Math.round(this.reads*(e>100?.5:.8))),this.growAfter=s+1e3),u&&!d?this.earnBack(i,s):(this.smoothFrames=0,d&&(!u||m||e>100)&&(this.ahead=Math.max(0,this.ahead-1),this.layers=Math.max(1,Math.floor(this.layers/(e>100?4:2)))),this.decodeSmooth=0)}else if(e<c){if(this.earnBack(i,s),s-this.activeWorkAt>250)return;this.computeFrames+=i,this.recoveryFrames+=i,this.recoveryFrames>=96&&(this.presentationMax=Math.min(this.presentationCap,this.presentationMax+4),this.recovery&&s>=this.growAfter&&this.reads<this.initial&&(this.reads=Math.min(this.initial,Math.round(this.reads*1.25))),this.recoveryFrames=0),this.presentationSmooth+=i,this.presentationSmooth>=24&&(this.presentationWindow=Math.min(this.presentationMax,this.presentationWindow+2),this.relaxedReadsAllowed&&this.presentationWindow>=Math.min(24,this.presentationCap)&&this.presentationMax>=Math.min(24,this.presentationCap)&&this.computeFrames>=192&&(s-this.fastMatrixAt<500||this.reads>this.initial)&&(this.reads=Math.min(2**34,Math.round(this.reads*1.25))),this.presentationSmooth=0)}}earnBack(e,n){n-this.decodeAt<250&&(this.decodeSmooth+=e,this.decodeSmooth>=96&&(this.layers=Math.max(this.layers,2),this.decodeSmooth=0)),this.smoothFrames+=e,this.smoothFrames>=96&&(this.ahead=Math.min(2,this.ahead+1),this.smoothFrames=0)}primePresentation(e,n,i=!0){this.presentationWindow=Math.max(2,Math.min(this.presentationCap,e)),this.relaxedReadsAllowed=i,this.reads=Math.max(this.initial,Math.min(2**34,n))}get maxPresentationFrames(){return this.presentationCap}setCadence(e){if(!Number.isFinite(e)||e<4)return;let n=Math.max(this.presentationBase,Math.round(400/e));this.presentationMax===this.presentationCap?this.presentationMax=n:this.presentationMax=Math.min(this.presentationMax,n),this.presentationCap=n,this.frameMs=e,this.presentationWindow=Math.min(this.presentationWindow,n)}get relaxationAllowed(){return this.relaxedReadsAllowed}get validatedPresentation(){return this.relaxedReadsAllowed&&this.presentationWindow>=Math.min(24,this.presentationCap)&&this.presentationMax>=this.presentationWindow&&this.computeFrames>=192?{reads:this.reads,window:this.presentationWindow,frameMs:Math.round(this.frameMs*10)/10}:null}layerSample(e,n,i){if(this.target<=0||!this.healthyFrame||!Number.isFinite(n)||n<=0||n>=this.target*Math.max(1,i)*.35)return;let s=Math.floor(e*this.target*Math.max(1,i)*.5/n);this.layers=Math.min(32,Math.max(this.layers,Math.min(e*2,s)))}sample(e,n,i,s=performance.now()){if(s-this.lastFrame<1e3){let a=Math.min(this.target,this.frameMs/2);this.initial>0&&a>0&&this.healthyFrame&&e>=this.reads/2&&n>=.1&&n<a*Math.max(1,i)&&(this.fastMatrixAt=s),this.initial>0&&a>0&&this.healthyFrame&&s>=this.growAfter&&e>=this.reads/2&&n>=.1&&n<a*Math.max(1,i)*.35&&(this.reads=Math.min(this.relaxedReadsAllowed&&this.presentationWindow>=Math.min(24,this.presentationCap)?2**34:this.initial,Math.round(this.reads*1.25)));return}if(this.initial<=0||this.target<=0||e<=0||!Number.isFinite(n)||n<.1||n>250)return;let r=e*this.target*Math.max(1,i)/n,o=this.reads*.8+r*.2;this.reads=Math.round(Math.max(1<<25,Math.min(this.initial,Math.max(this.reads*.75,Math.min(this.reads*1.25,o)))))}};function Or(t,e){let n=t/e;return n>2?n>=4?0:1-Math.log2(n/2):1}function Su(t,e,n,i){let s=.25*8**Or(n,i),r=e/n*i*s;return e>0&&n>0&&i>=4&&Number.isFinite(r)?Math.max(t,Math.min(2**34,Math.round(r))):t}function Au(t,e,n,i){return!(n>0)||!Number.isFinite(n)||!(i>=4)||e<=t?t:Math.round(t+(e-t)*Or(n,i))}async function Br(t,e,n=!1){let i=t.config,s=i.headDim,r=i.numHeads/i.numKvHeads,o=i.numKvHeads*s,a=(i.numHeads+2*i.numKvHeads)*s,u=new Map,c=new Float64Array(s),h=0,l=!1;t.reset();try{await t.forward(e,async(f,p,d)=>{if(p!=="q"&&p!=="qkvg"&&p!=="attn_out"&&p!=="kv")return;let m=u.get(f)??{};if(m[p]=await d(),u.set(f,m),p!=="kv")return;u.delete(f);let{q:g,qkvg:w,attn_out:v,kv:x}=m,k=i.layerTypes[f]==="sliding_attention";for(let y=0;y<g.rows;y++){let b=g.offset+y,S=k?Math.max(0,b-i.slidingWindow+1):0,$=0,T=0;for(let O=0;O<i.numHeads;O++){let L=Math.floor(O/r),_=y*g.dims+O*s,E=new Float64Array(b-S+1),C=-1/0;for(let N=S;N<=b;N++){let P=0,D=N*x.dims+L*s;for(let M=0;M<s;M++)P+=g.data[_+M]*x.data[D+M];E[N-S]=P,C=Math.max(C,P)}let F=0;c.fill(0);for(let N=S;N<=b;N++){let P=Math.exp(E[N-S]-C);F+=P;let D=N*x.dims+o+L*s;for(let M=0;M<s;M++)c[M]+=P*x.data[D+M]}let R=N=>i.attentionGate?1/(1+Math.exp(-w.data[y*w.dims+a+(i.gatePerDim?O*s+N:O)])):1;for(let N=0;N<s;N++){let P=c[N]/F*R(N),D=v.data[y*v.dims+O*s+N];Number.isFinite(D)||(h=1/0),$+=(D-P)**2,T+=P*P}}h=Math.max(h,Math.sqrt($/Math.max(T,1e-30)))}}),l=!0}finally{(!n||!l)&&t.reset()}return h}function Eu(t,e,n,i){let s=[];for(let r=0;r<e;){let o=i?(t+r)%i:t+r,a=o%n,u=Math.min(e-r,n-a,i?i-o:1/0);s.push({s0:r,row0:a,block:Math.floor(o/n),run:u}),r+=u}return s}function gp(t){let e=t.rows*t.slots;return t.ring?t.rows+e<=t.ring-t.window:t.pos0+t.rows+e<=t.positions}var _n=class{minBandRows(e){return 1}readsPerSlice=0;submittedWork=0;expectedFrameMs=16.7;presentationFrames=2;lastPresentationDrain=-1/0;workStartedAt;markGpuWork(){this.workStartedAt??=performance.now()}submitGpuWork(){this.workStartedAt!==void 0&&(this.submissionBudget.submitted(this.workStartedAt,performance.now()),this.workStartedAt=void 0)}sliceReads=0;sliceMatrixReads=0;sliceCalibrates=!0;budgets={load:new kn,prompt:new kn,decode:new kn(!0)};submissionBudget=this.budgets.load;phase="load";phaseAt=performance.timeOrigin+performance.now();lastObservedFrame=-1/0;lastFrameHealthy=!1;canRecoverPacing=!1;sampledPromptPacing=!1;promptFrameBudgetMs=0;slowFencePromptFps=40;configurePacing(e,n){for(let i of Object.values(this.budgets))i.configure(e,n,this.presentationFrames);this.readsPerSlice=this.submissionBudget.reads}get activePhase(){return this.phase}get groupsDecode(){return this.budgets.decode.recovery}allowPacingRecovery(){this.canRecoverPacing=!0}calibratePromptPacing(){if(!(!this.canRecoverPacing||this.sampledPromptPacing||this.expectedFrameMs>12||performance.now()-this.lastObservedFrame>500))return this.sampledPromptPacing=!0,this.measurePromptPacing()}async measurePromptPacing(){let e=0;for(let n=0;n<3;n++){let i=performance.now();await this.finish(),performance.now()-i>=3&&e++}e<2||(this.promptFrameBudgetMs=1e3/this.slowFencePromptFps,this.budgets.prompt.enableRecovery(160*2**20),this.budgets.decode.enableRecovery())}setPhase(e){this.phase!==e&&(this.submitGpuWork(),this.phase=e,this.phaseAt=performance.timeOrigin+performance.now(),this.submissionBudget=this.budgets[e],this.readsPerSlice=this.submissionBudget.reads,this.sliceReads=this.sliceMatrixReads=0,this.sliceCalibrates=!0)}resetPacing(e=!1){for(let n of Object.values(this.budgets))n.reset(e),n.heartbeat(this.lastObservedFrame,this.lastFrameHealthy);this.submissionBudget=this.budgets[this.phase],this.readsPerSlice=this.submissionBudget.reads,this.sliceReads=this.sliceMatrixReads=0,this.sliceCalibrates=!0}get presentationAdvice(){return{window:this.budgets.prompt.presentationWindow,max:this.budgets.prompt.presentationMax,relaxation:this.budgets.prompt.relaxationAllowed,cap:this.budgets.prompt.maxPresentationFrames}}get validatedPresentation(){return this.budgets.prompt.validatedPresentation}primePresentation(e,n,i=!0){this.budgets.prompt.primePresentation(e,n,i),this.readsPerSlice=this.submissionBudget.reads}get decodeLayers(){return this.submissionBudget.layers}decodeWork(){this.submissionBudget.decode()}observeFrames(e,n,i,s,r){if(!Number.isFinite(e)||!Number.isFinite(n)||e<4||n<4||i<1)return;let o=performance.now();this.lastObservedFrame=o,this.phase!=="load"&&(n=Math.max(n,this.promptFrameBudgetMs||0)),this.expectedFrameMs=n,this.lastFrameHealthy=e<n*1.8&&(r==null||r<=n*1.03);for(let a of Object.values(this.budgets))a.heartbeat(o,this.lastFrameHealthy,n);(s==null||s>=this.phaseAt)&&this.submissionBudget.frame(e,n,i,o,r,s==null?void 0:s-performance.timeOrigin),this.canRecoverPacing&&this.phase!=="load"&&!this.submissionBudget.recovery&&this.submissionBudget.quotaCollapsed&&n<=12&&e<=100&&(this.budgets.prompt.enableRecovery(),this.budgets.decode.enableRecovery()),this.readsPerSlice=this.submissionBudget.reads}async runAsync(e,n=1/0){let i=Array.isArray(e.output)?e.output[0]:e.output,s=e.rect??{x:0,y:0,width:i.width,height:i.height};if(this.submittedWork+=s.width*s.height*Math.max(1,e.work??1),this.readsPerSlice<=0)return this.run(e);e.name==="matmul"&&s.height>8&&this.submissionBudget?.work();let r=s.width*Math.max(1,e.work??1);this.sliceCalibrates&&=e.name!=="head"&&n===1/0;let o=async()=>{let a=this.sliceCalibrates&&this.sliceMatrixReads>=this.sliceReads*.75?this.sliceReads:0;this.sliceReads=this.sliceMatrixReads=0,this.sliceCalibrates=!0,await this.pace(1,!0,a)};if(e.bandColumns&&n===1/0&&s.height>=8){let a=e.bandColumns,u=s.height*Math.max(1,e.work??1),c=a;for(let h=s.x;h<s.x+s.width;){let l=Math.floor((this.readsPerSlice-this.sliceReads)/u/a)*a,f=h===s.x&&s.width*u<=this.readsPerSlice/8&&l<s.width;if((l<c||f)&&this.sliceReads>0){await o();continue}let p=Math.min(Math.max(l,c),s.x+s.width-h);this.run({...e,rect:{...s,x:h,width:p}}),this.sliceReads+=p*u,e.name==="matmul"&&(this.sliceMatrixReads+=p*u),h+=p,this.sliceReads+c*u>this.readsPerSlice&&await o()}return}for(let a=s.y;a<s.y+s.height;){let u=Math.max(this.minBandRows(s.width),Math.floor((this.readsPerSlice-this.sliceReads)/r)),c=e.name==="matmul"&&s.height>=32?32:1;if(c>1&&(u<c||a===s.y&&s.height*r<=this.readsPerSlice/8&&u<s.height)&&this.sliceReads>0&&this.readsPerSlice>=r*c){let f=this.sliceCalibrates&&this.sliceMatrixReads>=this.sliceReads*.75?this.sliceReads:0;this.sliceReads=this.sliceMatrixReads=0,this.sliceCalibrates=!0,await this.pace(1,!0,f);continue}let h=c>1&&u>=c?Math.floor((a+u)/c)*c-a:u,l=Math.min(h,Math.max(n,this.minBandRows(s.width)),s.y+s.height-a);if(this.run({...e,rect:{...s,y:a,height:l}}),this.sliceReads+=l*r,e.name==="matmul"&&s.height>8&&(this.sliceMatrixReads+=l*r),a+=l,this.sliceReads+r>this.readsPerSlice||n<1/0||c>1&&a<s.y+s.height){let f=this.sliceCalibrates&&this.sliceMatrixReads>=this.sliceReads*.75?this.sliceReads:0;this.sliceReads=this.sliceMatrixReads=0,this.sliceCalibrates=!0,await this.pace(1,!0,f)}}}paced=[];async pace(e,n=!1,i=0,s=0){n&&i===0&&(e=Math.min(e,this.submissionBudget.ahead)),n&&(i>0||this.phase==="load")&&this.presentationFrames>0&&performance.now()-this.lastPresentationDrain>=this.expectedFrameMs*(this.submissionBudget.presentationWindow||this.presentationFrames)&&(e=0,this.lastPresentationDrain=performance.now());let r=this.fence();for(this.submitGpuWork(),r&&this.paced.push({sync:r,at:performance.now(),reads:i,chunks:e+1,budget:this.submissionBudget,layers:s});this.paced.length>e&&!this.isLost;){let o=this.paced[0];if(this.fenceReady(o.sync)){this.deleteFence(o.sync),this.paced.shift();let u=performance.now()-o.at;o.budget.sample(o.reads,u,o.chunks),o.layers>0&&o.budget.layerSample(o.layers,u,o.chunks),this.readsPerSlice=this.submissionBudget.reads;continue}if(n){await this.wait(o.sync,o.budget,o.at);continue}if(performance.now()<this.throttledUntil){if(!this.readBack()){await this.wait(o.sync,o.budget,o.at);continue}for(let u of this.paced)this.deleteFence(u.sync);this.paced=[];break}let a=performance.now();await new Promise(u=>setTimeout(u,1)),performance.now()-a>50&&(this.throttledUntil=performance.now()+2e3)}}throttledUntil=0;yielder=null;yielded=[];yieldOnce(){return this.yielder||(this.yielder=new MessageChannel,this.yielder.port1.onmessage=()=>this.yielded.shift()?.()),new Promise(e=>{this.yielded.push(e),this.yielder?.port2.postMessage(null)})}pollsBeforeSleep=32;promptSpinMs=.25;polls=0;timedPolls=!0;async finish(){let e=this.fence();this.submitGpuWork();try{await this.wait(e)}finally{e&&this.deleteFence(e)}}};var ae=class extends Error{},q={BYTE:5120,UNSIGNED_BYTE:5121,UNSIGNED_INT:5125,FLOAT:5126,HALF_FLOAT:5131,RGBA:6408,RGBA32F:34836,RGBA4:32854,RGBA8:32856,UNSIGNED_SHORT_4_4_4_4:32819,RGBA16F:34842,R32F:33326,R32UI:33334,R8UI:33330,RGBA32UI:36208,RGBA8UI:36220,RGBA8I:36238,RED_INTEGER:36244,RGBA_INTEGER:36249};var vv=37447,yv=`#version 300 es
void main() {
  vec2 p = vec2(float((gl_VertexID << 1) & 2), float(gl_VertexID & 2));
  gl_Position = vec4(p * 2.0 - 1.0, 0.0, 1.0);
}`,bv={36208:16,34836:16,34842:8,36220:4,32854:2,36238:4,32856:4,33326:4,33334:4,33330:1},Xn=class extends _n{gl;limits;vertexShader;programs=new Map;framebuffers=new Map;nextId=1;lost=!1;bytes=0;draws=0;passes=0;trace=null;drawTrace=null;boundFb=null;skip=new Set;hints=1;repeat=new Set;repeatTimes=2;maxFragmentsPerDraw=1<<22;maxReadsPerDraw=1<<28;cacheState=!1;slowZeroFill=!0;coopThreads=0;sharesLoops=!1;cheapPasses=!1;boundProgram=null;textureUnit=0;boundTextures=new Map;constructor(e){super(),e.addEventListener("webglcontextlost",s=>{s.preventDefault(),this.lost=!0});let n=e.getContext("webgl2",{antialias:!1,depth:!1,stencil:!1,alpha:!0,premultipliedAlpha:!1,preserveDrawingBuffer:!1,powerPreference:"high-performance"});if(!n)throw new ae("This browser has no WebGL 2.");if(!n.getExtension("EXT_color_buffer_float"))throw new ae("This GPU can't render to float textures (EXT_color_buffer_float).");this.gl=n;let i=n.getExtension("WEBGL_debug_renderer_info");this.limits={maxTextureSize:n.getParameter(n.MAX_TEXTURE_SIZE),maxDrawBuffers:n.getParameter(n.MAX_DRAW_BUFFERS),maxTextureUnits:n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),renderer:String(i?n.getParameter(i.UNMASKED_RENDERER_WEBGL):n.getParameter(n.RENDERER))},typeof document>"u"&&(this.maxPollNs=Math.min(Number(n.getParameter(vv))||0,1e6)),this.vertexShader=this.shader(n.VERTEX_SHADER,yv),n.disable(n.DITHER),n.disable(n.BLEND),n.disable(n.DEPTH_TEST)}get isLost(){return this.lost||this.gl.isContextLost()}shader(e,n){let i=this.gl,s=i.createShader(e);if(!s)throw new ae("Couldn't create a shader.");if(i.shaderSource(s,n),i.compileShader(s),!i.getShaderParameter(s,i.COMPILE_STATUS)&&!i.isContextLost()){let r=i.getShaderInfoLog(s),o=n.split(`
`).map((a,u)=>`${String(u+1).padStart(4)} ${a}`).join(`
`);throw new ae(`Shader didn't compile: ${r}
${o}`)}return s}compiled={count:0,ms:0,slowest:[],times:new Map};salt="";program(e){let n=this.programs.get(e);if(n)return n;let i=performance.now();try{return this.compile(e)}finally{let s=performance.now()-i;this.compiled.count++,this.compiled.ms+=s,this.compiled.times.set(e,s);let r=e.split(`
`).find(o=>o.startsWith("uniform"))??"";this.compiled.slowest.push([Math.round(s),`${r.slice(0,40)} ${e.length}`]),this.compiled.slowest.sort((o,a)=>a[0]-o[0]),this.compiled.slowest.length=Math.min(this.compiled.slowest.length,8)}}compile(e){let n=this.gl,i=n.createProgram();if(!i)throw new ae("Couldn't create a program.");n.attachShader(i,this.vertexShader);let s=this.shader(n.FRAGMENT_SHADER,e+this.salt);n.attachShader(i,s),n.linkProgram(i),n.deleteShader(s);let r={program:i,uniforms:new Map,samplers:this.linked(i)};return this.programs.set(e,r),r}linked(e){let n=this.gl;if(!n.getProgramParameter(e,n.LINK_STATUS)&&!n.isContextLost())throw new ae(`Program didn't link: ${n.getProgramInfoLog(e)}`);let i=[],s=n.getProgramParameter(e,n.ACTIVE_UNIFORMS);for(let r=0;r<s;r++){let o=n.getActiveUniform(e,r);if(!o)continue;let a=o.type;(a===n.SAMPLER_2D||a===n.INT_SAMPLER_2D||a===n.UNSIGNED_INT_SAMPLER_2D)&&i.push(o.name)}return i}uniform(e,n){return e.uniforms.has(n)||e.uniforms.set(n,this.gl.getUniformLocation(e.program,n)),e.uniforms.get(n)??null}texture(e,n,i,s){let r=this.gl,o=this.limits.maxTextureSize;if(n>o||i>o||n<1||i<1)throw new ae(`A ${n}\xD7${i} texture is past this GPU's limit of ${o}.`);let a=r.createTexture();if(!a)throw new ae("Couldn't create a texture.");r.bindTexture(r.TEXTURE_2D,a),this.boundTextures.set(this.textureUnit,a),r.texStorage2D(r.TEXTURE_2D,1,e,n,i),r.texParameteri(r.TEXTURE_2D,r.TEXTURE_MIN_FILTER,r.NEAREST),r.texParameteri(r.TEXTURE_2D,r.TEXTURE_MAG_FILTER,r.NEAREST),r.texParameteri(r.TEXTURE_2D,r.TEXTURE_WRAP_S,r.CLAMP_TO_EDGE),r.texParameteri(r.TEXTURE_2D,r.TEXTURE_WRAP_T,r.CLAMP_TO_EDGE),s&&(r.pixelStorei(r.UNPACK_ALIGNMENT,1),this.markGpuWork(),r.texSubImage2D(r.TEXTURE_2D,0,0,0,n,i,s.format,s.type,s.pixels));let u=n*i*(bv[e]??16);this.bytes+=u;let c={id:this.nextId++,tex:a,width:n,height:i,internal:e,bytes:u};return this.live.add(c),c}live=new Set;dispose(){let e=this.gl;if(!e.isContextLost()){for(let n of[...this.live])this.delete(n);for(let n of this.framebuffers.values())e.deleteFramebuffer(n);this.framebuffers.clear();for(let n of this.programs.values())e.deleteProgram(n.program);this.programs.clear(),e.deleteShader(this.vertexShader);for(let n of this.paced)e.deleteSync(n.sync);e.finish()}this.lastOutput=null,this.paced.length=0,e.getExtension("WEBGL_lose_context")?.loseContext()}async disposePaced(){try{let e=0;for(let n of this.live){if(this.isLost)break;this.delete(n),e+=n.bytes,e>=64*2**20&&(await this.finish(),e=0)}}catch(e){if(!this.isLost)throw e}finally{this.dispose()}}write(e,n,i){let s=this.gl;s.bindTexture(s.TEXTURE_2D,e.tex),this.boundTextures.set(this.textureUnit,e.tex),s.pixelStorei(s.UNPACK_ALIGNMENT,1),s.texSubImage2D(s.TEXTURE_2D,0,n.x,n.y,n.width,n.height,i.format,i.type,i.pixels)}canRender(e){let n=this.gl,i=e.length;if(i>this.limits.maxDrawBuffers||i>n.getParameter(n.MAX_COLOR_ATTACHMENTS))return!1;let s=o=>o===q.RGBA32UI||o===q.R32UI||o===q.R8UI,r=e.map(o=>this.texture(o,1,1));try{let o=e.map((h,l)=>s(h)?`layout(location = ${l}) out uvec4 o${l};`:`layout(location = ${l}) out vec4 o${l};`).join(`
`),a=e.map((h,l)=>s(h)?`o${l} = uvec4(${l+1}u, 2u, 3u, 4u);`:`o${l} = vec4(${l+1}.0, 2.0, 3.0, 4.0);`).join(" "),u=this.program(`#version 300 es
precision highp float;
${o}
void main() { ${a} }`);this.run({program:u,inputs:{},output:i===1?r[0]:r,rect:{x:0,y:0,width:1,height:1}}),n.bindFramebuffer(n.FRAMEBUFFER,this.framebuffer(i===1?r[0]:r));let c=!0;return e.forEach((h,l)=>{n.readBuffer(n.COLOR_ATTACHMENT0+l);let f=s(h)?new Uint32Array(4):new Float32Array(4);s(h)?n.readPixels(0,0,1,1,n.RGBA_INTEGER,n.UNSIGNED_INT,f):n.readPixels(0,0,1,1,n.RGBA,n.FLOAT,f);let p=h===q.R32UI||h===q.R8UI?1:4;for(let d=0;d<p;d++)f[d]!==(d===0?l+1:d+1)&&(c=!1)}),n.readBuffer(n.COLOR_ATTACHMENT0),c&&n.getError()===n.NO_ERROR}catch{return!1}finally{n.bindFramebuffer(n.FRAMEBUFFER,null),this.boundFb=null,r.forEach(o=>this.delete(o))}}outOfMemory(){let e=this.gl,n=e.isContextLost();for(let i=e.getError();i!==e.NO_ERROR&&!n;i=e.getError())n=i===e.OUT_OF_MEMORY||i===e.CONTEXT_LOST_WEBGL;return n}delete(e){for(let[n,i]of this.framebuffers)n.split(",").includes(String(e.id))&&(this.gl.deleteFramebuffer(i),this.framebuffers.delete(n));this.gl.deleteTexture(e.tex);for(let[n,i]of this.boundTextures)i===e.tex&&this.boundTextures.delete(n);this.live.delete(e),this.bytes-=e.bytes,this.lastOutput===e&&(this.lastOutput=null)}framebuffer(e){let n=Array.isArray(e)?e:[e],i=n.map(r=>r.id).join(","),s=this.framebuffers.get(i);if(!s){let r=this.gl;if(n.length>this.limits.maxDrawBuffers)throw new ae(`This GPU draws into ${this.limits.maxDrawBuffers} textures at once; a pass needs ${n.length}.`);let o=r.createFramebuffer();if(!o)throw new ae("Couldn't create a framebuffer.");s=o,r.bindFramebuffer(r.FRAMEBUFFER,s),n.forEach((u,c)=>r.framebufferTexture2D(r.FRAMEBUFFER,r.COLOR_ATTACHMENT0+c,r.TEXTURE_2D,u.tex,0)),n.length>1&&r.drawBuffers(n.map((u,c)=>r.COLOR_ATTACHMENT0+c));let a=r.checkFramebufferStatus(r.FRAMEBUFFER);if(a!==r.FRAMEBUFFER_COMPLETE&&!r.isContextLost())throw new ae(`Can't render to this texture (framebuffer status 0x${a.toString(16)}).`);this.framebuffers.set(i,s)}return s}run(e){if(this.isLost)throw new ae("The GPU context was lost.");if(e.name&&this.skip.has(e.name))return;let n=this.gl,i=e.program,s=Array.isArray(e.output)?e.output:[e.output];if(i.samplers.length>this.limits.maxTextureUnits)throw new ae(`This GPU reads ${this.limits.maxTextureUnits} textures in a pass; one needs ${i.samplers.length}.`);this.lastOutput=s[0],(!this.cacheState||this.boundProgram!==i.program)&&(n.useProgram(i.program),this.boundProgram=i.program);let r=0;for(let h of i.samplers){let l=e.inputs[h];if(!l)throw new ae(`Pass is missing input ${h}.`);if(s.some(f=>f.tex===l.tex))throw new ae(`Pass reads and writes ${h}.`);(!this.cacheState||this.boundTextures.get(r)!==l.tex)&&((!this.cacheState||this.textureUnit!==r)&&n.activeTexture(n.TEXTURE0+r),this.textureUnit=r,n.bindTexture(n.TEXTURE_2D,l.tex),this.boundTextures.set(r,l.tex)),(!this.cacheState||!i.samplersBound)&&n.uniform1i(this.uniform(i,h),r),r++}i.samplersBound=!0,this.cacheState||i.uniformValues?.clear();for(let[h,l]of Object.entries(e.uniforms??{})){let f=this.uniform(i,h);f!==null&&(this.cacheState&&!this.uniformChanged(i,h,l)||(typeof l=="number"?n.uniform1f(f,l):"int"in l?n.uniform1i(f,l.int):"ivec4"in l?n.uniform4i(f,...l.ivec4):"ivec4s"in l?n.uniform4iv(f,Int32Array.from(l.ivec4s)):l.length===2?n.uniform2f(f,l[0],l[1]):l.length===3?n.uniform3f(f,l[0],l[1],l[2]):n.uniform4f(f,l[0],l[1],l[2],l[3])))}let o=this.framebuffer(e.output);o!==this.boundFb?(this.passes++,this.trace?.push(`${e.name??""}(${i.samplers.join(",")})`),this.boundFb=o,n.bindFramebuffer(n.FRAMEBUFFER,o)):this.cacheState||n.bindFramebuffer(n.FRAMEBUFFER,o);let a=e.rect??{x:0,y:0,width:s[0].width,height:s[0].height};this.hints&1?(n.enable(n.SCISSOR_TEST),n.scissor(a.x,a.y,a.width,a.height)):n.disable(n.SCISSOR_TEST),this.hints&2&&n.invalidateSubFramebuffer(n.FRAMEBUFFER,s.map((h,l)=>n.COLOR_ATTACHMENT0+l),a.x,a.y,a.width,a.height);let u=Math.max(1,Math.floor(Math.min(this.maxFragmentsPerDraw,this.maxReadsPerDraw/Math.max(1,e.work??1))/a.width)),c=e.name&&this.repeat.has(e.name)?this.repeatTimes:1;for(let h=0;h<c;h++)for(let l=a.y;l<a.y+a.height;l+=u){let f=Math.min(u,a.y+a.height-l);if(n.viewport(a.x,l,a.width,f),this.markGpuWork(),n.drawArrays(n.TRIANGLES,0,3),this.draws++,this.drawTrace){let p=`${e.name??""}(${i.samplers.join(",")})`;this.drawTrace.set(p,(this.drawTrace.get(p)??0)+1)}}}sameUniformArray(e,n){if(e.length!==n.length)return!1;for(let i=0;i<e.length;i++)if(!Object.is(e[i],n[i]))return!1;return!0}uniformChanged(e,n,i){let s=e.uniformValues??=new Map,r=s.get(n);if(typeof i=="number"){if(typeof r=="number"&&Object.is(r,i))return!1;s.set(n,i)}else if("int"in i){if(r&&typeof r=="object"&&"int"in r&&r.int===i.int)return!1;s.set(n,{int:i.int})}else if("ivec4"in i){if(r&&typeof r=="object"&&"ivec4"in r&&this.sameUniformArray(r.ivec4,i.ivec4))return!1;s.set(n,{ivec4:[...i.ivec4]})}else if("ivec4s"in i){if(r&&typeof r=="object"&&"ivec4s"in r&&this.sameUniformArray(Array.from(r.ivec4s),Array.from(i.ivec4s)))return!1;s.set(n,{ivec4s:Array.from(i.ivec4s)})}else{if(Array.isArray(r)&&this.sameUniformArray(r,i))return!1;s.set(n,[...i])}return!0}read(e,n={x:0,y:0,width:e.width,height:e.height}){return this.readStart(e,n)()}lastOutput=null;fence(){let e=this.gl,n=e.fenceSync(e.SYNC_GPU_COMMANDS_COMPLETE,0);return e.flush(),n}deleteFence(e){this.gl.deleteSync(e)}readBack(){let e=this.lastOutput;if(this.isLost)return!0;let n=this.gl;if(!e)return n.finish(),!0;let i=e.internal===n.RGBA32F||e.internal===n.RGBA16F,s=this.framebuffer(e);return n.bindFramebuffer(n.FRAMEBUFFER,s),this.boundFb=s,i?n.readPixels(0,0,1,1,n.RGBA,n.FLOAT,new Float32Array(4)):e.internal===n.RGBA32UI?n.readPixels(0,0,1,1,n.RGBA_INTEGER,n.UNSIGNED_INT,new Uint32Array(4)):n.finish(),!0}zero(e){let n=this.gl,i;try{i=this.framebuffer(e)}catch{return}n.bindFramebuffer(n.FRAMEBUFFER,i),this.boundFb=i,n.disable(n.SCISSOR_TEST),e.internal===q.RGBA32UI||e.internal===q.R32UI||e.internal===q.R8UI||e.internal===q.RGBA8UI?n.clearBufferuiv(n.COLOR,0,new Uint32Array(4)):e.internal===q.RGBA8I?n.clearBufferiv(n.COLOR,0,new Int32Array(4)):n.clearBufferfv(n.COLOR,0,new Float32Array(4)),this.markGpuWork()}flush(){this.gl.flush(),this.submitGpuWork()}readStart(e,n={x:0,y:0,width:e.width,height:e.height}){let i=this.gl,s=new Float32Array(n.width*n.height*4),r=i.createBuffer();if(!r)throw new ae("Couldn't create a pixel buffer.");this.boundFb=this.framebuffer(e),i.bindFramebuffer(i.FRAMEBUFFER,this.boundFb),i.bindBuffer(i.PIXEL_PACK_BUFFER,r),i.bufferData(i.PIXEL_PACK_BUFFER,s.byteLength,i.STREAM_READ),i.readPixels(n.x,n.y,n.width,n.height,i.RGBA,i.FLOAT,0),i.bindBuffer(i.PIXEL_PACK_BUFFER,null);let o=i.fenceSync(i.SYNC_GPU_COMMANDS_COMPLETE,0);i.flush(),this.submitGpuWork();let a=this.submissionBudget,u=performance.now(),c=!1,h=()=>{c||(c=!0,o&&i.deleteSync(o),i.deleteBuffer(r))};return Object.assign(async()=>{if(c)throw new Error("This read was cancelled.");try{await this.wait(o,a,u),i.bindBuffer(i.PIXEL_PACK_BUFFER,r),i.getBufferSubData(i.PIXEL_PACK_BUFFER,0,s),i.bindBuffer(i.PIXEL_PACK_BUFFER,null)}finally{h()}return s},{cancel:h})}async readBytes(e){let n=this.gl,i=e.internal===q.RGBA32UI;if(!i&&e.internal!==q.RGBA32F)throw new Error(`Can't read back a texture of format ${e.internal}.`);let s=new Uint8Array(e.width*e.height*16),r=n.createBuffer();if(!r)throw new ae("Couldn't create a pixel buffer.");let o=null;try{return this.boundFb=this.framebuffer(e),n.bindFramebuffer(n.FRAMEBUFFER,this.boundFb),n.bindBuffer(n.PIXEL_PACK_BUFFER,r),n.bufferData(n.PIXEL_PACK_BUFFER,s.byteLength,n.STREAM_READ),i?n.readPixels(0,0,e.width,e.height,n.RGBA_INTEGER,n.UNSIGNED_INT,0):n.readPixels(0,0,e.width,e.height,n.RGBA,n.FLOAT,0),n.bindBuffer(n.PIXEL_PACK_BUFFER,null),o=n.fenceSync(n.SYNC_GPU_COMMANDS_COMPLETE,0),n.flush(),this.submitGpuWork(),await this.wait(o,this.submissionBudget,performance.now()),n.bindBuffer(n.PIXEL_PACK_BUFFER,r),n.getBufferSubData(n.PIXEL_PACK_BUFFER,0,s),n.bindBuffer(n.PIXEL_PACK_BUFFER,null),s}finally{o&&n.deleteSync(o),n.deleteBuffer(r)}}readNow(e,n={x:0,y:0,width:e.width,height:e.height}){let i=this.gl,s=new Float32Array(n.width*n.height*4);return this.boundFb=this.framebuffer(e),i.bindFramebuffer(i.FRAMEBUFFER,this.boundFb),i.readPixels(n.x,n.y,n.width,n.height,i.RGBA,i.FLOAT,s),this.submitGpuWork(),s}maxPollNs=0;fenceReady(e,n=!1){let i=this.gl,s=i.clientWaitSync(e,0,n&&this.timedPolls&&this.maxPollNs||0);if(s===i.WAIT_FAILED)throw new ae("Waiting on the GPU failed.");return s===i.ALREADY_SIGNALED||s===i.CONDITION_SATISFIED}async wait(e,n=this.submissionBudget,i=performance.now()){if(this.isLost)throw new ae("The GPU context was lost.");if(!e||this.fenceReady(e))return;n.waiting(i);let s=performance.now(),r=this.promptFrameBudgetMs>0?8:2;try{for(let o=0;;o++){let a=this.phase==="prompt"&&this.promptSpinMs>=0&&!(this.timedPolls&&this.maxPollNs>0)?performance.now()-s>=this.promptSpinMs:this.phase!=="load"&&this.pollsBeforeSleep>0&&performance.now()-s>=r&&++this.polls%this.pollsBeforeSleep===0;if(o<2e3&&!a)await this.yieldOnce();else if(performance.now()<this.throttledUntil){this.readBack();return}else{let u=performance.now();await new Promise(c=>setTimeout(c,1)),performance.now()-u>50&&(this.throttledUntil=performance.now()+2e3)}if(this.isLost)throw new ae("The GPU context was lost.");if(this.fenceReady(e,this.phase==="prompt"))return}}finally{n.completed(performance.now())}}};var zr={float:"f",int:"i",uint:"u",bool:"b"},wp={"":"f",i:"i",u:"u",b:"b"},Nt={sampler2D:"f",usampler2D:"u",isampler2D:"i"};function Ae(t){if(t in zr)return{base:zr[t],n:1};let e=/^([iub]?)vec([234])$/.exec(t);return e?{base:wp[e[1]],n:Number(e[2])}:null}function wt(t,e){return e===1?{f:"float",i:"int",u:"uint",b:"bool"}[t]:`${t==="f"?"":t}vec${e}`}var Kr=t=>t in zr||t in Nt||t==="void"||/^[iub]?vec[234]$/.test(t),$n={f:"f32",i:"i32",u:"u32",b:"bool"};function Te(t){let e=/^(\w+)\[(\d+)\]$/.exec(t);if(e)return`array<${Te(e[1])}, ${e[2]}>`;let n=Ae(t);if(!n)throw new Error(`No WGSL type for ${t}.`);return n.n===1?$n[n.base]:`vec${n.n}<${$n[n.base]}>`}var xp=["<<=",">>=","++","--","<<",">>","<=",">=","==","!=","&&","||","^^","+=","-=","*=","/=","%=","&=","|=","^=","+","-","*","/","%","<",">","=","!","~","&","|","^","?",":","(",")","[","]","{","}",",",";","."];function vp(t){let e=[],n=0,i=t;for(;n<i.length;){let s=i[n];if(s===`
`||s===" "||s==="	"||s==="\r"){n++;continue}if(s==="/"&&i[n+1]==="/"){for(;n<i.length&&i[n]!==`
`;)n++;continue}if(s==="/"&&i[n+1]==="*"){let o=i.indexOf("*/",n+2);n=o<0?i.length:o+2;continue}if(s==="#"){for(;n<i.length&&i[n]!==`
`;)n++;continue}if(/[A-Za-z_]/.test(s)){let o=n+1;for(;o<i.length&&/\w/.test(i[o]);)o++;e.push({k:"id",v:i.slice(n,o)}),n=o;continue}if(/[0-9]/.test(s)||s==="."&&/[0-9]/.test(i[n+1])){let o=/^(0[xX][0-9a-fA-F]+[uU]?|(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?[fFuU]?)/.exec(i.slice(n));if(!o)throw new Error(`Bad number at ${i.slice(n,n+20)}`);e.push({k:"num",v:o[0]}),n+=o[0].length;continue}let r=xp.find(o=>i.startsWith(o,n));if(!r)throw new Error(`Unexpected ${JSON.stringify(s)} in GLSL.`);e.push({k:"op",v:r}),n+=r.length}return e.push({k:"eof",v:""}),e}var Tu=new Set(["highp","mediump","lowp","flat","in"]),Gr=class t{t;p=0;constructor(e){this.t=e}peek(e=0){return this.t[this.p+e]}next(){return this.t[this.p++]}is(e,n=0){let i=this.peek(n);return i.k!=="num"&&i.v===e}eat(e){let n=this.next();if(n.v!==e)throw new Error(`Expected ${e}, got ${n.v||"end"} (GLSL token ${this.p}).`)}ident(){let e=this.next();if(e.k!=="id")throw new Error(`Expected a name, got ${e.v}.`);return e.v}skipQualifiers(){for(;this.peek().k==="id"&&Tu.has(this.peek().v);)this.p++}atType(){let e=0;for(;this.peek(e).k==="id"&&(Tu.has(this.peek(e).v)||this.peek(e).v==="const");)e++;let n=this.peek(e);return n.k==="id"&&Kr(n.v)&&this.peek(e+1).k==="id"}shader(){let e={uniforms:[],samplers:[],outputs:[],globals:[],fns:[]};for(;this.peek().k!=="eof";){if(this.is(";")){this.p++;continue}if(this.is("precision")){for(;!this.is(";");)this.p++;this.p++;continue}let n=-1;if(this.is("layout")){if(this.p++,this.eat("("),this.ident()!=="location")throw new Error("Only layout(location) is supported.");this.eat("="),n=Number(this.next().v),this.eat(")")}if(this.is("uniform")){this.p++,this.skipQualifiers();let o=this.ident();for(;;){let a=this.ident();if(o in Nt?e.samplers.push({type:o,name:a}):e.uniforms.push({type:this.arraySuffix(o),name:a}),!this.is(","))break;this.p++}this.eat(";");continue}if(this.is("out")){this.p++,this.skipQualifiers();let o=this.ident(),a=this.ident();this.eat(";"),e.outputs.push({type:o,name:a,location:n<0?0:n});continue}let i=this.is("const");i&&this.p++,this.skipQualifiers();let s=this.ident(),r=this.ident();if(this.is("(")){this.p++;let o=[];for(;!this.is(")");){if(this.skipQualifiers(),this.is("void")&&this.is(")",1)){this.p++;break}if(this.is("out")||this.is("inout"))throw new Error("out parameters aren't supported.");this.skipQualifiers();let a=this.ident();o.push({type:a,name:this.ident()}),this.is(",")&&this.p++}if(this.eat(")"),this.is(";")){this.p++;continue}e.fns.push({ret:s,name:r,params:o,body:this.blockBody()});continue}for(let o of this.declarators(s,r))e.globals.push({konst:i,decl:o});this.eat(";")}return e}arraySuffix(e){if(!this.is("["))return e;this.p++;let n=this.next().v;return this.eat("]"),`${e}[${n}]`}declarators(e,n){let i=[],s=n;for(;;){let r=this.arraySuffix(e),o;if(this.is("=")&&(this.p++,o=this.assignment()),i.push({type:r,name:s,...o&&{init:o}}),!this.is(","))break;this.p++,s=this.ident()}return i}blockBody(){this.eat("{");let e=[];for(;!this.is("}");)e.push(this.statement());return this.eat("}"),e}statement(){if(this.is("{"))return{k:"block",body:this.blockBody()};if(this.is(";"))return this.p++,{k:"empty"};if(this.is("if")){this.p++,this.eat("(");let e=this.expression();this.eat(")");let n=this.statement();return this.is("else")?(this.p++,{k:"if",c:e,a:n,b:this.statement()}):{k:"if",c:e,a:n}}if(this.is("for")){this.p++,this.eat("(");let e;this.is(";")?this.p++:e=this.simple(!0);let n=this.is(";")?void 0:this.expression();this.eat(";");let i=this.is(")")?void 0:this.expression();return this.eat(")"),{k:"for",...e&&{init:e},...n&&{c:n},...i&&{step:i},body:this.statement()}}if(this.is("while")){this.p++,this.eat("(");let e=this.expression();return this.eat(")"),{k:"while",c:e,body:this.statement()}}if(this.is("break"))return this.p++,this.eat(";"),{k:"break"};if(this.is("continue"))return this.p++,this.eat(";"),{k:"continue"};if(this.is("return")){if(this.p++,this.is(";"))return this.p++,{k:"return"};let e=this.expression();return this.eat(";"),{k:"return",e}}return this.simple(!0)}simple(e){if(this.atType()){let i=this.is("const");i&&this.p++,this.skipQualifiers();let s=this.ident(),r=this.declarators(s,this.ident());return e&&this.eat(";"),{k:"decl",konst:i,vars:r}}let n=this.expression();return e&&this.eat(";"),{k:"expr",e:n}}expression(){let e=this.assignment();if(this.is(","))throw new Error("The comma operator isn't supported.");return e}assignment(){let e=this.ternary(),n=this.peek();return n.k==="op"&&/^([-+*/%&|^]|<<|>>)?=$/.test(n.v)&&n.v!=="=="?(this.p++,{k:"assign",op:n.v,a:e,b:this.assignment()}):e}ternary(){let e=this.binary(0);if(!this.is("?"))return e;this.p++;let n=this.assignment();return this.eat(":"),{k:"tern",c:e,a:n,b:this.assignment()}}static LEVELS=[["||"],["^^"],["&&"],["|"],["^"],["&"],["==","!="],["<",">","<=",">="],["<<",">>"],["+","-"],["*","/","%"]];binary(e){if(e===t.LEVELS.length)return this.unary();let n=this.binary(e+1);for(;;){let i=this.peek();if(i.k!=="op"||!t.LEVELS[e].includes(i.v))return n;this.p++,n={k:"bin",op:i.v,a:n,b:this.binary(e+1)}}}unary(){let e=this.peek();return e.k==="op"&&["-","+","!","~","++","--"].includes(e.v)?(this.p++,{k:"un",op:e.v,a:this.unary()}):this.postfix()}postfix(){let e=this.primary();for(;;){if(this.is(".")){this.p++,e={k:"field",a:e,f:this.ident()};continue}if(this.is("[")){this.p++;let n=this.expression();this.eat("]"),e={k:"index",a:e,i:n};continue}if(this.is("++")||this.is("--")){e={k:"post",op:this.next().v,a:e};continue}return e}}primary(){let e=this.next();if(e.k==="num")return{k:"num",v:e.v};if(e.k==="op"&&e.v==="("){let n=this.expression();return this.eat(")"),n}if(e.k!=="id")throw new Error(`Unexpected ${e.v||"end"} in an expression.`);if(this.is("(")){this.p++;let n=[];for(;!this.is(")");){if(this.is("void")&&this.is(")",1)){this.p++;break}n.push(this.assignment()),this.is(",")&&this.p++}return this.eat(")"),{k:"call",f:e.v,args:n}}return{k:"id",v:e.v}}},Mu=new Set(["abs","sign","floor","ceil","fract","exp","exp2","log","log2","sqrt","sin","cos","tan","tanh","round","trunc","min","max","clamp","mix","pow","smoothstep","roundEven"]),Dr={inversesqrt:"inverseSqrt",unpackHalf2x16:"unpack2x16float",packHalf2x16:"pack2x16float",roundEven:"round"},Ir={lessThan:"<",lessThanEqual:"<=",greaterThan:">",greaterThanEqual:">=",equal:"==",notEqual:"!="},Lr={floatBitsToUint:"u",floatBitsToInt:"i",uintBitsToFloat:"f",intBitsToFloat:"f"},jr=class{s;variant;scopes=[];globals=new Map;overloads=new Map;fnOut=new Map;temps=0;uses=new Map;current=null;rgba4;coop=null;lanes=1;P;U;constructor(e,n){this.s=e,this.variant=n,this.rgba4=new Set(n.rgba4??[]),this.P=`${n.embed?.prefix??""}v_`,this.U=`${n.embed?.prefix??""}U`;for(let i of e.fns){let s=this.overloads.get(i.name)??[];s.push(i),this.overloads.set(i.name,s)}for(let[i,s]of this.overloads)s.forEach((r,o)=>this.fnOut.set(r,s.length===1?this.P+i:`${this.P}${i}_${o}`));for(let i of e.uniforms)this.globals.set(i.name,{type:i.type,out:`${this.U}.${this.P}${i.name}`});for(let i of e.samplers)this.globals.set(i.name,{type:i.type,out:this.P+i.name});for(let i of e.outputs)this.globals.set(i.name,{type:i.type,out:this.P+i.name});for(let i of e.globals)this.globals.set(i.decl.name,{type:i.decl.type,out:this.P+i.decl.name});this.globals.set("gl_FragCoord",{type:"vec4",out:"fc"}),(n.lanes??1)>1&&(this.coop=Ur(e),this.coop&&(this.lanes=n.lanes))}lookup(e){for(let i=this.scopes.length-1;i>=0;i--){let s=this.scopes[i].get(e);if(s)return s}let n=this.globals.get(e);if(!n)throw new Error(`Unknown name ${e}.`);return n.type in Nt&&this.current&&this.uses.get(this.current)?.samplers.add(e),n}typeOf(e){switch(e.k){case"num":return/^0[xX]/.test(e.v)?/[uU]$/.test(e.v)?"uint":"int":/[uU]$/.test(e.v)?"uint":/[.eE]|[fF]$/.test(e.v)?"float":"int";case"id":return e.v==="true"||e.v==="false"?"bool":this.lookup(e.v).type;case"assign":return this.typeOf(e.a);case"tern":return this.typeOf(e.a);case"post":return this.typeOf(e.a);case"un":return e.op==="!"?"bool":this.typeOf(e.a);case"field":{let n=Ae(this.typeOf(e.a));if(!n)throw new Error(`.${e.f} of a non-vector.`);return wt(n.base,e.f.length)}case"index":{let n=this.typeOf(e.a),i=/^(\w+)\[\d+\]$/.exec(n);if(i)return i[1];let s=Ae(n);if(!s)throw new Error("Indexing a non-vector.");return wt(s.base,1)}case"bin":{if(["<",">","<=",">=","==","!=","&&","||","^^"].includes(e.op))return"bool";let n=this.typeOf(e.a);if(e.op==="<<"||e.op===">>")return n;let i=this.typeOf(e.b);return(Ae(n)?.n??1)>=(Ae(i)?.n??1)?n:i}case"call":return this.callType(e)}}callType(e){let n=e.f;if(Kr(n))return n;if(n==="texelFetch"){let i=this.typeOf(e.args[0]);return wt(Nt[i]??"f",4)}if(Mu.has(n))return n==="mix"?this.typeOf(e.args[0]):e.args.map(s=>this.typeOf(s)).reduce((s,r)=>(Ae(r)?.n??1)>(Ae(s)?.n??1)?r:s);if(n==="step")return this.typeOf(e.args[1]);if(n==="inversesqrt"||n==="normalize")return this.typeOf(e.args[0]);if(n==="dot"||n==="length"||n==="distance")return"float";if(n==="unpackHalf2x16")return"vec2";if(n==="packHalf2x16")return"uint";if(n in Lr){let i=Ae(this.typeOf(e.args[0]));return wt(Lr[n],i?.n??1)}return n in Ir?wt("b",Ae(this.typeOf(e.args[0]))?.n??1):n==="any"||n==="all"?"bool":n==="not"?this.typeOf(e.args[0]):this.resolve(e).ret}resolve(e){let n=this.overloads.get(e.f);if(!n)throw new Error(`Unknown function ${e.f}.`);if(n.length===1)return n[0];let i=e.args.map(r=>this.typeOf(r)),s=n.find(r=>r.params.length===i.length&&r.params.every((o,a)=>o.type===i[a]));if(!s)throw new Error(`No overload of ${e.f} takes (${i.join(", ")}).`);return s}heavy(e){switch(e.k){case"num":case"id":return!1;case"call":return e.f==="texelFetch"||this.overloads.has(e.f)||e.args.some(n=>this.heavy(n));case"bin":return this.heavy(e.a)||this.heavy(e.b);case"un":case"post":case"field":return this.heavy(e.a);case"index":return this.heavy(e.a)||this.heavy(e.i);case"tern":return this.heavy(e.c)||this.heavy(e.a)||this.heavy(e.b);case"assign":return!0}}convert(e,n,i){if(n===i)return e;let s=Ae(n),r=Ae(i);if(!s||!r)return e;if(s.n===r.n)return`${Te(i)}(${e})`;if(s.n===1)return`${Te(i)}(${s.base===r.base?e:`${$n[r.base]}(${e})`})`;throw new Error(`Can't convert ${n} to ${i}.`)}expr(e,n){switch(e.k){case"num":{let i=e.v;return/^0[xX]/.test(i)?i.replace(/U$/,"u"):(i=i.replace(/[fF]$/,""),/[uU]$/.test(i)?i.replace(/U$/,"u"):(i.startsWith(".")&&(i="0"+i),i=i.replace(/\.(?=[eE]|$)/,".0"),i))}case"id":return e.v==="true"||e.v==="false"?e.v:this.lookup(e.v).out;case"field":return`${this.expr(e.a,n)}.${e.f.replace(/[rgba]/g,i=>"xyzw"["rgba".indexOf(i)])}`;case"index":return`${this.expr(e.a,n)}[${this.expr(e.i,n)}]`;case"post":case"un":if(e.op==="++"||e.op==="--"){if(!n.hoist)throw new Error("++/-- inside an expression isn't supported.");if(n.pre.push(`${this.expr(e.a,n)}${e.op};`),e.k==="un")return this.expr(e.a,n);throw new Error("Postfix ++/-- inside an expression isn't supported.")}return`(${e.op}${this.expr(e.a,n)})`;case"assign":throw new Error("Assignments inside expressions aren't supported.");case"tern":{let i=this.typeOf(e.a);if(n.hoist&&(this.heavy(e.a)||this.heavy(e.b))){let r=`t${this.temps++}`,o=this.expr(e.c,n),a={pre:[],hoist:!0,indent:n.indent+"  "},u=this.coerce(e.a,i,a),c={pre:[],hoist:!0,indent:n.indent+"  "},h=this.coerce(e.b,i,c),l=n.indent;return n.pre.push(`var ${r}: ${Te(i)};`,`if (${o}) {`,...a.pre.map(f=>`  ${f}`),`  ${r} = ${u};`,"} else {",...c.pre.map(f=>`  ${f}`),`  ${r} = ${h};`,"}"),r}let s={...n,hoist:!1};return`select(${this.coerce(e.b,i,s)}, ${this.coerce(e.a,i,s)}, ${this.expr(e.c,s)})`}case"bin":return this.binary(e,n);case"call":return this.call(e,n)}}coerce(e,n,i){let s=this.typeOf(e),r=this.expr(e,i);if(s===n)return r;let o=Ae(s),a=Ae(n);return o&&a&&o.n===1&&a.n>1&&o.base===a.base?`${Te(n)}(${r})`:r}binary(e,n){let i=this.typeOf(e.a),s=this.typeOf(e.b),r=Ae(i),o=Ae(s);if(e.op==="&&"||e.op==="||"){let c=this.expr(e.b,{...n,hoist:!1});return`(${this.expr(e.a,n)} ${e.op} ${c})`}if(e.op==="^^")return`(${this.expr(e.a,n)} != ${this.expr(e.b,n)})`;let a=this.expr(e.a,n),u=this.expr(e.b,n);if(e.op==="<<"||e.op===">>"){let c=r?.n??1,h=wt("u",c);return e.b.k==="num"&&!/^0[xX]/.test(e.b.v)&&!/[.eE]/.test(e.b.v)?(u=`${e.b.v.replace(/[uU]$/,"")}u`,c>1&&(u=`${Te(h)}(${u})`)):o&&(o.base!=="u"||o.n!==c)&&(u=this.convert(u,s,h)),`(${a} ${e.op} ${u})`}return(e.op==="=="||e.op==="!=")&&r&&r.n>1?e.op==="=="?`all(${a} == ${u})`:`any(${a} != ${u})`:(r&&o&&r.n!==o.n&&["&","|","^","<",">","<=",">=","==","!="].includes(e.op)&&(r.n===1?a=`${Te(s)}(${a})`:u=`${Te(i)}(${u})`),`(${a} ${e.op} ${u})`)}call(e,n){let i=e.f,s=()=>e.args.map(a=>this.expr(a,n));if(Kr(i)){let a=Ae(i);if(!a)throw new Error(`Can't construct ${i}.`);let u=e.args.map(l=>this.typeOf(l)),c=s();if(a.n===1){let l=Ae(u[0]),f=l&&l.n>1?`${c[0]}.x`:c[0];return`${$n[a.base]}(${f})`}if(c.length===1){let l=Ae(u[0]);return l&&l.n>a.n?this.convert(`${c[0]}.${"xyzw".slice(0,a.n)}`,wt(l.base,a.n),i):this.convert(c[0],u[0],i)}let h=c.map((l,f)=>{let p=Ae(u[f]);return!p||p.base===a.base?l:p.n===1?`${$n[a.base]}(${l})`:`${Te(wt(a.base,p.n))}(${l})`});return`${Te(i)}(${h.join(", ")})`}if(i==="texelFetch"){let a=e.args[0],c=`textureLoad(${this.expr(a,n)}, ${this.expr(e.args[1],n)}, ${this.expr(e.args[2],n)})`;return a.k==="id"&&this.rgba4.has(a.v)?`${this.P}rgba4(${c}.x)`:c}if(i in Ir){let[a,u]=s();return`(${a} ${Ir[i]} ${u})`}if(i in Lr){let a=this.callType(e);return`bitcast<${Te(a)}>(${s()[0]})`}if(i==="not")return`(!${s()[0]})`;if(i==="mix"&&Ae(this.typeOf(e.args[2]))?.base==="b"){let[a,u,c]=s();return`select(${a}, ${u}, ${c})`}if(Mu.has(i)||i==="step"){let a=this.callType(e),u=Ae(a),c=e.args.map((h,l)=>{let f=this.typeOf(h),p=Ae(f),d=this.expr(h,n);return i==="mix"&&l===2?d:u&&p&&u.n>1&&p.n===1?`${Te(a)}(${d})`:d});return`${Dr[i]??i}(${c.join(", ")})`}if(i in Dr||["dot","length","distance","normalize","any","all"].includes(i))return`${Dr[i]??i}(${s().join(", ")})`;let r=this.resolve(e);this.current&&this.uses.get(this.current)?.fns.add(r),e.args.forEach(a=>{if(a.k==="id"&&this.rgba4.has(a.v)&&!this.scopes.some(u=>u.has(a.v)))throw new Error(`An RGBA4 texture (${a.v}) passed to ${e.f}: not supported.`)});let o=e.args.map((a,u)=>this.coerce(a,r.params[u].type,n));return`${this.fnOut.get(r)}(${o.join(", ")})`}stmt(e,n,i){let s=()=>({pre:[],hoist:!0,indent:i}),r=(o,a)=>{for(let u of o.pre)n.push(i+u);n.push(i+a)};switch(e.k){case"empty":return;case"block":{n.push(`${i}{`),this.block(e.body,n,i+"  "),n.push(`${i}}`);return}case"decl":{for(let o of e.vars){let a=s(),u=o.init?this.coerce(o.init,o.type,a):void 0,c=this.scopes[this.scopes.length-1],h=`${this.P}${o.name}${c.has(o.name)||this.shadows(o.name)?`_${this.temps++}`:""}`;c.set(o.name,{type:o.type,out:h}),r(a,u===void 0?`var ${h}: ${Te(o.type)};`:`${e.konst?"let":"var"} ${h}: ${Te(o.type)} = ${u};`)}return}case"expr":{let o=e.e,a=s();if(o.k==="assign"){let u=this.typeOf(o.a),c=this.expr(o.a,a);if(o.a.k==="field"&&o.a.f.length>1)throw new Error("Swizzle writes aren't supported.");let h,l=o.op.slice(0,-1);if(l==="<<"||l===">>"){h=this.binary({k:"bin",op:l,a:o.a,b:o.b},a),r(a,`${c} = ${h};`);return}let f=this.typeOf(o.b);h=this.expr(o.b,a);let p=Ae(u),d=Ae(f);p&&d&&p.n>1&&d.n===1&&(l===""||["&","|","^"].includes(l))&&(h=`${Te(u)}(${h})`),r(a,`${c} ${o.op} ${h};`);return}if(o.k==="post"||o.k==="un"&&(o.op==="++"||o.op==="--")){r(a,`${this.expr(o.a,a)}${o.op};`);return}if(o.k==="call"){let u=this.expr(o,a);r(a,this.typeOf(o)==="void"?`${u};`:`_ = ${u};`);return}throw new Error("An expression statement that does nothing.")}case"if":{let o=s();r(o,`if (${this.expr(e.c,o)}) {`),this.body(e.a,n,i+"  "),e.b&&(n.push(`${i}} else {`),this.body(e.b,n,i+"  ")),n.push(`${i}}`);return}case"for":{if(this.coop&&e===this.coop.loop){this.coopFor(e,n,i);return}let o=this.constantTrips(e);if(o){let p=e.init.vars[0];for(let d=o.from;d<o.to;d++)n.push(`${i}{`),this.scopes.push(new Map([[p.name,{type:"int",out:`${this.P}${p.name}`}]])),n.push(`${i}  let ${this.P}${p.name}: i32 = ${d};`),this.body(e.body,n,i+"  "),this.scopes.pop(),n.push(`${i}}`);return}n.push(`${i}{`);let a=i+"  ";this.scopes.push(new Map);let u=[];e.init&&this.stmt(e.init,u,"");let c="";if(u.length===1)c=u[0].replace(/;$/,"");else for(let p of u)n.push(a+p);let h={pre:[],hoist:!1,indent:a},l=e.c?this.expr(e.c,h):"",f="";if(e.step){let p=[];if(this.stmt({k:"expr",e:e.step},p,""),p.length!==1)throw new Error("A for step must be one statement.");f=p[0].replace(/;$/,"")}n.push(`${a}for (${c}; ${l}; ${f}) {`),this.body(e.body,n,a+"  "),n.push(`${a}}`),this.scopes.pop(),n.push(`${i}}`);return}case"while":{let o={pre:[],hoist:!1,indent:i};n.push(`${i}while (${this.expr(e.c,o)}) {`),this.body(e.body,n,i+"  "),n.push(`${i}}`);return}case"break":n.push(`${i}break;`);return;case"continue":n.push(`${i}continue;`);return;case"return":{if(!e.e){n.push(`${i}return;`);return}let o=s();r(o,`return ${this.coerce(e.e,this.current?.ret??"void",o)};`);return}}}coopFor(e,n,i){let r=e.init.vars[0],o=e.c,a=this.lanes,u=i+"  ";n.push(`${i}{`);let c={pre:[],hoist:!1,indent:u},h=this.coerce(r.init,"int",c),l=this.coerce(o.b,"int",c),f=this.lookup(this.coop.acc);if(n.push(`${u}let init_ = ${f.out};`,`${u}${f.out} = ${Te(f.type)}();`),this.variant.subgroups){n.push(`${u}let lo_: i32 = ${h};`,`${u}let hi_: i32 = ${l};`,`${u}for (var it_ = lo_ + i32(lane); it_ < hi_; it_ += ${a}) {`),this.scopes.push(new Map([[r.name,{type:"int",out:`${this.P}${r.name}`}]])),n.push(`${u}  let ${this.P}${r.name}: i32 = it_;`),this.body(e.body,n,u+"  "),this.scopes.pop(),n.push(`${u}}`);for(let p=a>>1;p>0;p>>=1)n.push(`${u}${f.out} += subgroupShuffleXor(${f.out}, ${p}u);`);n.push(`${u}${f.out} = init_ + ${f.out};`,`${i}}`);return}n.push(`${u}let lo_: i32 = ${h};`,`${u}let hi_: i32 = ${l};`,`${u}coopTrips[li] = max(0, (hi_ - lo_ - i32(lane) + ${a-1}) / ${a});`,`${u}workgroupBarrier();`,`${u}if (li == 0u) { var t_ = 0; for (var j_ = 0u; j_ < ${this.coopThreads()}u; j_++) { t_ = max(t_, coopTrips[j_]); } coopMax = t_; }`,`${u}let n_ = workgroupUniformLoad(&coopMax);`,`${u}for (var it_ = 0; it_ < n_; it_++) {`),this.scopes.push(new Map([[r.name,{type:"int",out:`${this.P}${r.name}`}]])),n.push(`${u}  let ${this.P}${r.name}: i32 = lo_ + i32(lane) + it_ * ${a};`,`${u}  if (${this.P}${r.name} < hi_) {`),this.body(e.body,n,u+"    "),this.scopes.pop(),n.push(`${u}  }`,`${u}}`,`${u}coopAcc[li] = ${f.out};`,`${u}workgroupBarrier();`,`${u}for (var s_ = ${a>>1}u; s_ > 0u; s_ >>= 1u) {`,`${u}  if (lane < s_) { coopAcc[li] += coopAcc[li + s_]; }`,`${u}  workgroupBarrier();`,`${u}}`,`${u}${f.out} = init_ + coopAcc[li - lane];`,`${i}}`)}constantTrips(e){let n=this.variant.unroll??0;if(!n||!e.init||e.init.k!=="decl"||e.init.vars.length!==1)return null;let i=e.init.vars[0],s=l=>l&&l.k==="num"&&/^\d+$/.test(l.v)?Number(l.v):null,r=s(i.init),o=e.c,a=o&&o.k==="bin"&&o.op==="<"&&o.a.k==="id"&&o.a.v===i.name?s(o.b):null,u=e.step;if(r===null||a===null||a-r>n||a<=r||!u||!((u.k==="post"||u.k==="un")&&u.op==="++"&&u.a.k==="id"&&u.a.v===i.name))return null;let c=!0,h=l=>{l&&(l.k==="break"||l.k==="continue"||l.k==="return"?c=!1:l.k==="block"?l.body.forEach(h):l.k==="if"?(h(l.a),h(l.b)):(l.k==="for"||l.k==="while")&&h(l.body))};return h(e.body),!c||Fu([e.body],i.name)?null:{from:r,to:a}}coopThreads(){return this.variant.workgroup[0]*this.variant.workgroup[1]}shadows(e){return this.scopes.length===2&&!!this.scopes[0].get(e)}body(e,n,i){e.k==="block"?this.block(e.body,n,i):(this.scopes.push(new Map),this.stmt(e,n,i),this.scopes.pop())}block(e,n,i){this.scopes.push(new Map);for(let s of e)this.stmt(s,n,i);this.scopes.pop()}fn(e){this.current=e,this.uses.set(e,{samplers:new Set,fns:new Set});let n=new Map;for(let a of e.params)n.set(a.name,{type:a.type,out:this.P+a.name});this.scopes=[n];let i=[],s=e.params.filter(a=>!(a.type in Nt)&&Fu(e.body,a.name)),r=e.params.map(a=>`${s.includes(a)?"a_":this.P}${a.name}: ${a.type in Nt?`texture_2d<${$n[Nt[a.type]]}>`:Te(a.type)}`).join(", "),o=e.name==="main"?`${this.P}main`:this.fnOut.get(e)??this.P+e.name;i.push(`fn ${o}(${r})${e.ret==="void"?"":` -> ${Te(e.ret)}`} {`);for(let a of s)i.push(`  var ${this.P}${a.name} = a_${a.name};`);return this.block(e.body,i,"  "),i.push("}"),this.scopes=[],this.current=null,i}translate(){let e=this.s,n=e.fns.find(k=>k.name==="main");if(!n)throw new Error("The shader has no main.");let i=new Map;for(let k of e.fns)i.set(k,this.fn(k));let s=new Set,r=k=>{if(!s.has(k)){s.add(k);for(let y of this.uses.get(k)?.fns??[])r(y)}};r(n);let o=new Set;for(let k of s)for(let y of this.uses.get(k)?.samplers??[])o.add(y);let a=e.samplers.filter(k=>o.has(k.name)),u=new Map,c=16,h=["  rect: vec4<u32>,"];for(let k of e.uniforms){let y=/^(\w+)\[(\d+)\]$/.exec(k.type),b=y?4:Ae(k.type)?.n??1;if(Ae(y?y[1]:k.type)?.base==="b")throw new Error("bool uniforms aren't supported.");let S=y?16:b===1?4:b===2?8:16;c=Math.ceil(c/S)*S,u.set(k.name,{type:k.type,offset:c}),c+=y?16*Number(y[2]):4*b,h.push(`  ${this.P}${k.name}: ${Te(k.type)},`)}let l=Math.ceil(c/16)*16,f=[],p=this.variant.embed?.binding??0;f.push(`struct ${this.U}niforms {
${h.join(`
`)}
}`),f.push(`@group(0) @binding(${p}) var<uniform> ${this.U}: ${this.U}niforms;`),a.forEach((k,y)=>{let b=this.rgba4.has(k.name)?"u32":$n[Nt[k.type]];f.push(`@group(0) @binding(${p+y+1}) var ${this.P}${k.name}: texture_2d<${b}>;`)});let d=[...e.outputs].sort((k,y)=>k.location-y.location);if(d.length!==this.variant.outputs.length)throw new Error(`The shader writes ${d.length} outputs; the pass gives ${this.variant.outputs.length}.`);d.forEach((k,y)=>{this.variant.embed||f.push(`@group(0) @binding(${a.length+1+y}) var out${y}: texture_storage_2d<${this.variant.outputs[y]}, write>;`),f.push(`var<private> ${this.P}${k.name}: ${Te(k.type)};`)}),this.variant.embed||f.push("var<private> fc: vec4<f32>;");let m=this.lanes;if(m>1&&this.variant.subgroups)f.unshift("enable subgroups;","diagnostic(off, subgroup_uniformity);"),f.push("var<private> lane: u32;","var<private> li: u32;");else if(m>1){let k=this.coopThreads(),y=Te(this.globalsOfMain(n).get(this.coop.acc));f.push("var<private> lane: u32;","var<private> li: u32;",`var<workgroup> coopAcc: array<${y}, ${k}>;`,`var<workgroup> coopTrips: array<i32, ${k}>;`,"var<workgroup> coopMax: i32;")}this.rgba4.size&&f.push(`fn ${this.P}rgba4(u: u32) -> vec4<f32> { return vec4<f32>(vec4<u32>(u >> 12u, u >> 8u, u >> 4u, u) & vec4<u32>(15u)) / 15.0; }`);for(let k of e.globals){let y={pre:[],hoist:!1,indent:""};if(k.konst&&k.decl.init)f.push(`const ${this.P}${k.decl.name}: ${Te(k.decl.type)} = ${this.coerce(k.decl.init,k.decl.type,y)};`);else{if(k.decl.init)throw new Error("Initialized global variables aren't supported.");f.push(`var<private> ${this.P}${k.decl.name}: ${Te(k.decl.type)};`)}}for(let k of e.fns)s.has(k)&&f.push(i.get(k).join(`
`));if(this.variant.embed){if(m>1)throw new Error("A merged shader can't share its loops.");return{code:f.join(`
`),samplers:a.map(k=>({name:k.name,kind:this.rgba4.has(k.name)?"u":Nt[k.type]})),uniforms:u,uniformBytes:l,outputs:d.length,lanes:1,workgroup:[64,1],embedded:{main:`${this.P}main`,uniforms:this.U,outputs:d.map((k,y)=>{let b=Ae(k.type),S=this.variant.outputs[y],$=/uint$/.test(S)?"u":/sint$/.test(S)?"i":"f",T=`${this.P}${k.name}`;return b.n<4&&(T=`${Te(wt(b.base,4))}(${T}${b.n===1?", 0, 0, 1":b.n===2?", 0, 1":", 1"})`),b.base!==$&&(T=`${Te(wt($,4))}(${T})`),{name:T,type:S}})}}}let g=this.coopThreads(),[w,v]=m>1?[m,g/m]:this.variant.workgroup,x=d.map((k,y)=>{let b=Ae(k.type),S=/uint$/.test(this.variant.outputs[y])?"u":/sint$/.test(this.variant.outputs[y])?"i":"f",$=`${this.P}${k.name}`;return b.n<4&&($=`${Te(wt(b.base,4))}(${$}${b.n===1?", 0, 0, 1":b.n===2?", 0, 1":", 1"})`),b.base!==S&&($=`${Te(wt(S,4))}(${$})`),`  textureStore(out${y}, p, ${$});`});return m>1?f.push(`@compute @workgroup_size(${w}, ${v})`,"fn main(@builtin(local_invocation_id) l: vec3<u32>, @builtin(workgroup_id) w: vec3<u32>) {","  lane = l.x;",`  li = l.y * ${m}u + l.x;`,`  let tx = w.x * ${v}u + l.y;`,`  let inside = tx < ${this.U}.rect.z;`,`  let p = vec2<u32>(min(tx, ${this.U}.rect.z - 1u), w.y) + ${this.U}.rect.xy;`,"  fc = vec4<f32>(vec2<f32>(p) + 0.5, 0.0, 1.0);",`  ${this.P}main();`,"  if (inside && lane == 0u) {",...x.map(k=>`  ${k}`),"  }","}"):f.push(`@compute @workgroup_size(${w}, ${v})`,"fn main(@builtin(global_invocation_id) id: vec3<u32>) {",`  if (id.x >= ${this.U}.rect.z || id.y >= ${this.U}.rect.w) { return; }`,`  let p = id.xy + ${this.U}.rect.xy;`,"  fc = vec4<f32>(vec2<f32>(p) + 0.5, 0.0, 1.0);",`  ${this.P}main();`,...x,"}"),{code:f.join(`
`),samplers:a.map(k=>({name:k.name,kind:this.rgba4.has(k.name)?"u":Nt[k.type]})),uniforms:u,uniformBytes:l,outputs:d.length,lanes:m,workgroup:[w,v]}}globalsOfMain(e){let n=new Map;for(let i of e.body)if(i.k==="decl")for(let s of i.vars)n.set(s.name,s.type);return n}};function Ur(t){let e=t.fns.find(r=>r.name==="main");if(!e)return null;let n=!1,i=(r,o)=>{r&&(o(r),r.k==="block"?r.body.forEach(a=>i(a,o)):r.k==="if"?(i(r.a,o),i(r.b,o)):r.k==="for"?(i(r.init,o),i(r.body,o)):r.k==="while"&&i(r.body,o))};if(e.body.forEach(r=>i(r,o=>{o.k==="return"&&(n=!0)})),n)return null;let s=new Set;for(let r of e.body){if(r.k==="decl"&&r.vars.forEach(x=>s.add(x.name)),r.k!=="for"||!r.init||r.init.k!=="decl"||r.init.vars.length!==1)continue;let o=r.init.vars[0];if(o.type!=="int"||!o.init)continue;let a=r.c;if(!a||a.k!=="bin"||a.op!=="<"||a.a.k!=="id"||a.a.v!==o.name)continue;let u=r.step;if(!u||!((u.k==="post"||u.k==="un")&&u.op==="++"&&u.a.k==="id"&&u.a.v===o.name))continue;let c=!0,h=new Set,l=new Map,f=x=>x.k==="id"?x.v:x.k==="field"||x.k==="index"?f(x.a):null,p=x=>{if(x)switch(x.k){case"assign":{let k=f(x.a);k&&l.set(k,[...l.get(k)??[],x.op]),p(x.b);return}case"post":case"un":{if(x.op==="++"||x.op==="--"){let k=f(x.a);k&&l.set(k,[...l.get(k)??[],x.op])}p(x.a);return}case"bin":p(x.a),p(x.b);return;case"tern":p(x.c),p(x.a),p(x.b);return;case"call":x.args.forEach(p);return;case"field":p(x.a);return;case"index":p(x.a),p(x.i);return}};if(i(r.body,x=>{x.k==="break"||x.k==="continue"||x.k==="return"?c=!1:x.k==="decl"?x.vars.forEach(k=>{h.add(k.name),p(k.init)}):x.k==="expr"?p(x.e):x.k==="if"?p(x.c):x.k==="for"?(p(x.c),p(x.step)):x.k==="while"&&p(x.c)}),!c)return null;let d=[...l].filter(([x])=>!h.has(x));if(d.length!==1)return null;let[m,g]=d[0];if(m===o.name||!s.has(m)||g.some(x=>x!=="+="))return null;let w=new Set,v=x=>{x.k==="id"?w.add(x.v):x.k==="bin"?(v(x.a),v(x.b)):x.k==="un"||x.k==="post"||x.k==="field"?v(x.a):x.k==="call"?x.args.forEach(v):x.k==="index"?(v(x.a),v(x.i)):x.k==="tern"&&(v(x.c),v(x.a),v(x.b))};return v(a.b),w.has(m)||w.has(o.name)?null:{loop:r,acc:m}}return null}function Fu(t,e){let n=r=>r.k==="id"?r.v===e:r.k==="field"||r.k==="index"?n(r.a):!1,i=r=>{if(!r)return!1;switch(r.k){case"assign":return n(r.a)||i(r.b);case"post":return n(r.a);case"un":return(r.op==="++"||r.op==="--")&&n(r.a)||i(r.a);case"bin":return i(r.a)||i(r.b);case"tern":return i(r.c)||i(r.a)||i(r.b);case"call":return r.args.some(i);case"field":return i(r.a);case"index":return i(r.a)||i(r.i);default:return!1}},s=r=>{if(!r)return!1;switch(r.k){case"block":return r.body.some(s);case"decl":return r.vars.some(o=>i(o.init));case"expr":return i(r.e);case"if":return i(r.c)||s(r.a)||s(r.b);case"for":return s(r.init)||i(r.c)||i(r.step)||s(r.body);case"while":return i(r.c)||s(r.body);case"return":return i(r.e);default:return!1}};return t.some(s)}function Ru(t){return new Gr(vp(t)).shader()}function Wr(t,e){return new jr(t,e).translate()}var yp=[zr,wp,Nt,Ae,wt,Kr,$n,Te,xp,vp,Tu,Gr,Mu,Dr,Ir,Lr,jr,Ur,Fu,Ru,Wr];var Hr={[q.RGBA32UI]:{format:"rgba32uint",bytes:16,storage:!0},[q.RGBA32F]:{format:"rgba32float",bytes:16,storage:!0},[q.RGBA16F]:{format:"rgba16float",bytes:8,storage:!0},[q.RGBA8UI]:{format:"rgba8uint",bytes:4,storage:!0},[q.RGBA8I]:{format:"rgba8sint",bytes:4,storage:!0},[q.RGBA8]:{format:"rgba8unorm",bytes:4,storage:!0},[q.RGBA4]:{format:"r16uint",bytes:2,storage:!1},[q.R32F]:{format:"r32float",bytes:4,storage:!0},[q.R32UI]:{format:"r32uint",bytes:4,storage:!0},[q.R8UI]:{format:"r8uint",bytes:1,storage:!1}};function Sn(t){let e=Hr[t];if(!e)throw new ae(`WebGPU has no format for GL format 0x${t.toString(16)}.`);return e}var ht={MAP_READ:1,COPY_SRC:4,COPY_DST:8,UNIFORM:64,STORAGE:128,QUERY_RESOLVE:512},ls={COPY_SRC:1,COPY_DST:2,TEXTURE_BINDING:4,STORAGE_BINDING:8},Ai=-1,At=4,Cu=1,An=(t,e)=>Math.ceil(t/e)*e;function bp(t){let e=new Uint16Array(t.length),n=new Float32Array(1),i=new Uint32Array(n.buffer);for(let s=0;s<t.length;s++){n[0]=t[s];let r=i[0],o=r>>>16&32768,a=r>>>23&255,u=r&8388607;if(a===255)e[s]=o|31744|(u?512:0);else{let c=a-127+15;if(c>=31)e[s]=o|31744;else if(c<=0)if(c<-10)e[s]=o;else{u|=8388608;let h=14-c,l=u>>>h,f=u&(1<<h)-1,p=1<<h-1;(f>p||f===p&&l&1)&&l++,e[s]=o|l}else{let h=c<<10|u>>>13,l=u&8191;(l>4096||l===4096&&h&1)&&h++,e[s]=o|h}}}return e}var Yn=class t extends _n{device;limits;bytes=0;draws=0;passes=0;trace=null;drawTrace=null;skip=new Set;hints=1;cacheState=!1;slowZeroFill=!1;repeat=new Set;repeatTimes=2;maxFragmentsPerDraw=1<<24;maxReadsPerDraw=2**32;salt="";compiled={count:0,ms:0,slowest:[],times:new Map};profile=null;querySet=null;queryNames=[];profiling=[];errors=[];programs=new Map;nextId=1;nextVariant=1;lost=!1;oom=!1;live=new Set;encoder=null;computePass=null;transient=[];doomed=[];ring=new Uint8Array(1<<20);ringUsed=0;uniformBuffer;bindGroups=new Map;groupsByTexture=new Map;uniformAlign;static async create(){let e=globalThis.navigator?.gpu;if(!e)return null;let n=await e.requestAdapter({powerPreference:"high-performance"});if(!n)return null;let i=o=>n.limits[o],s=await n.requestDevice({requiredFeatures:["timestamp-query","subgroups"].filter(o=>n.features.has(o)&&(o!=="subgroups"||t.useSubgroups)),requiredLimits:{maxTextureDimension2D:i("maxTextureDimension2D"),maxStorageTexturesPerShaderStage:i("maxStorageTexturesPerShaderStage"),maxSampledTexturesPerShaderStage:i("maxSampledTexturesPerShaderStage"),maxBufferSize:i("maxBufferSize")}}),r=n.info;return new t(s,`WebGPU ${[r.vendor,r.architecture,r.device,r.description].filter(Boolean).join(" ")}`,r)}static useSubgroups=!0;constructor(e,n,i){super(),this.device=e,this.limits={maxTextureSize:e.limits.maxTextureDimension2D,maxDrawBuffers:e.limits.maxStorageTexturesPerShaderStage,maxTextureUnits:e.limits.maxSampledTexturesPerShaderStage,renderer:n},this.uniformAlign=e.limits.minUniformBufferOffsetAlignment;let s=i?.subgroupMinSize??0;this.subgroups=t.useSubgroups&&e.features.has("subgroups")&&s>=2,this.subgroupSize=Math.min(32,2**Math.floor(Math.log2(Math.max(1,s)))),this.uniformBuffer=e.createBuffer({size:this.ring.byteLength,usage:ht.UNIFORM|ht.COPY_DST}),e.lost.then(()=>{this.lost=!0}),e.addEventListener("uncapturederror",r=>{let o=r.error;o instanceof GPUOutOfMemoryError&&(this.oom=!0),this.errors.length<8&&this.errors.push(o.message),console.error(`WebGPU: ${o.message}`)})}get isLost(){return this.lost}program(e){let n=this.programs.get(e);if(n)return n;let i=performance.now(),s=Ru(e),r={shader:s,coop:Ur(s)!==null,source:e,variants:new Map,values:new Map,samplers:s.samplers.map(o=>o.name)};return this.programs.set(e,r),this.count(e,performance.now()-i),r}count(e,n){this.compiled.count++,this.compiled.ms+=n,this.compiled.times.set(e,n);let i=e.split(`
`).find(s=>s.startsWith("uniform"))??"";this.compiled.slowest.push([Math.round(n),`${i.slice(0,40)} ${e.length}`]),this.compiled.slowest.sort((s,r)=>r[0]-s[0]),this.compiled.slowest.length=Math.min(this.compiled.slowest.length,8)}coopThreads=0;sharesLoops=!0;cheapPasses=!0;subgroups;subgroupSize;static coarse=!1;static noPass={setBindGroup(){},dispatchWorkgroups(){}};deferPipelines=!1;pendingPipelines=[];dryRun=!1;startDryRun(){this.flushQueue(),this.dryRun=!0,this.deferPipelines=!0}endDryRun(){this.flushQueue(),this.dryRun=!1,this.deferPipelines=!1}get compiling(){return this.pendingPipelines.length>0}pipelineOf(e){return!e.pipeline&&!this.deferPipelines&&e.descriptor&&(e.pipeline=this.device.createComputePipeline(e.descriptor)),e.pipeline}async settlePipelines(){let e=this.pendingPipelines;this.pendingPipelines=[],await Promise.all(e)}makePipeline(e,n){if(!this.deferPipelines)return this.device.createComputePipeline(e);this.pendingPipelines.push(this.device.createComputePipelineAsync(e).then(n,i=>{this.errors.push(`pipeline: ${i.message}`),n(this.device.createComputePipeline(e))}))}static workgroup=null;variant(e,n,i,s,r){let o=n.map(S=>Sn(S.internal).format),a=e.samplers.filter(S=>i[S]?.internal===q.RGBA4),u=t.workgroup??(r<4?[64,1]:r>=32&&this.phase==="prompt"?[8,8]:[16,4]),c=s*r,h=e.coop&&this.coopThreads>0&&c*2<=this.coopThreads?Math.min(this.subgroups?this.subgroupSize:32,2**Math.floor(Math.log2(this.coopThreads/c))):1,l=this.phase==="prompt"?0:t.unroll,f=`${o.join(",")}|${a.join(",")}|${u.join("x")}|${h}|${l}`,p=e.variants.get(f);if(p)return p;let d=performance.now(),m=Wr(e.shader,{outputs:o,rgba4:a,workgroup:u,lanes:h,subgroups:this.subgroups,unroll:l}),g=this.device,w=[{binding:0,visibility:At,buffer:{type:"uniform",hasDynamicOffset:!0,minBindingSize:m.uniformBytes}}];m.samplers.forEach((S,$)=>w.push({binding:$+1,visibility:At,texture:{sampleType:S.kind==="u"?"uint":S.kind==="i"?"sint":"unfilterable-float"}})),o.forEach((S,$)=>w.push({binding:m.samplers.length+1+$,visibility:At,storageTexture:{access:"write-only",format:S}}));let v=g.createBindGroupLayout({entries:w}),x=g.createShaderModule({code:m.code}),k={layout:g.createPipelineLayout({bindGroupLayouts:[v]}),compute:{module:x,entryPoint:"main"}},y={t:m,formats:o,rgba4:a,unroll:l,pipeline:void 0,layout:v,workgroup:m.workgroup,id:this.nextVariant++,descriptor:k},b=this.makePipeline(k,S=>{y.pipeline??=S});return b&&(y.pipeline=b),p=y,e.variants.set(f,p),this.count(`${f}
${e.source}`,performance.now()-d),p}nativeProgram(e){let n=this.natives.get(e.code);if(n)return n;let i={native:e,pipelines:new Map,values:new Map,samplers:[...e.inputs,...e.buffers??[]].map(s=>s.name)};return this.natives.set(e.code,i),i}natives=new Map;writers=new Map;lastWriter(e){return this.writers.get(e.id)}runNative(e,n){this.flushQueue();let i=n.native,s=i.buffers??[],r=Array.isArray(e.output)?e.output:[e.output],o=e.rect??{x:0,y:0,width:r[0].width,height:r[0].height},a=r.map(v=>v.internal===Ai?"buffer":Sn(v.internal).format),u=a.join(","),c=n.pipelines.get(u);if(!c){let v=performance.now(),x=[{binding:0,visibility:At,buffer:{type:"uniform",hasDynamicOffset:!0,minBindingSize:this.nativeBytes(i)}}];i.inputs.forEach(($,T)=>x.push({binding:T+1,visibility:At,texture:{sampleType:$.kind==="u"?"uint":"unfilterable-float"}})),s.forEach(($,T)=>x.push({binding:i.inputs.length+1+T,visibility:At,buffer:{type:"read-only-storage"}})),a.forEach(($,T)=>x.push($==="buffer"?{binding:i.inputs.length+s.length+1+T,visibility:At,buffer:{type:"storage"}}:{binding:i.inputs.length+s.length+1+T,visibility:At,storageTexture:{access:"write-only",format:$}}));let k=this.device.createBindGroupLayout({entries:x}),y={layout:this.device.createPipelineLayout({bindGroupLayouts:[k]}),compute:{module:this.device.createShaderModule({code:i.code}),entryPoint:"main"}},b={pipeline:void 0,layout:k,id:this.nextVariant++,descriptor:y},S=this.makePipeline(y,$=>{b.pipeline??=$});S&&(b.pipeline=S),c=b,n.pipelines.set(u,c),this.count(`native ${i.code.slice(0,40)}`,performance.now()-v)}let h=[...i.inputs,...s].map(({name:v})=>{let x=e.inputs[v];if(!x)throw new ae(`Pass is missing input ${v}.`);return x});for(let[v,x]of Object.entries(e.uniforms??{}))n.values.set(v,x);for(let v of h)this.touched.set(v.id,this.generation);for(let v of r)this.touched.set(v.id,this.generation),this.writers.set(v.id,n);let l=`n${c.id}|${h.map(v=>v.id).join(",")}|${r.map(v=>v.id).join(",")}`,f=this.bindGroups.get(l);if(!f){let v=[{binding:0,resource:{buffer:this.uniformBuffer,size:this.nativeBytes(i)}}];h.forEach((x,k)=>v.push({binding:k+1,resource:x.internal===Ai?{buffer:x.tex}:x.tex.createView()})),r.forEach((x,k)=>v.push({binding:h.length+1+k,resource:x.internal===Ai?{buffer:x.tex}:x.tex.createView()})),f=this.device.createBindGroup({layout:c.layout,entries:v}),this.bindGroups.set(l,f);for(let x of[...h,...r]){let k=this.groupsByTexture.get(x.id);k||this.groupsByTexture.set(x.id,k=new Set),k.add(l)}}let p=new ArrayBuffer(this.nativeBytes(i)),d=new Int32Array(p),m=new Float32Array(p);i.uniforms.forEach(({name:v,type:x},k)=>{let y=n.values.get(v),b=typeof y=="number"?y:y&&"int"in y?y.int:0;x==="int"?d[4+k]=b:m[4+k]=b});let g=this.pushUniforms(new Uint8Array(p),o.x,o.y,o.width,o.height);this.profile&&!t.coarse&&this.device.features.has("timestamp-query")&&this.timed(`native ${e.name??""} ${o.width}x${o.height}`);let w=this.computePassFor(this.pipelineOf(c));w.setBindGroup(0,f,[g]),this.markGpuWork(),w.dispatchWorkgroups(...i.groups(o)),this.passes++,this.draws++}nativeBytes(e){return An(16+4*e.uniforms.length,16)}texture(e,n,i,s){let r=this.limits.maxTextureSize;if(n>r||i>r||n<1||i<1)throw new ae(`A ${n}\xD7${i} texture is past this GPU's limit of ${r}.`);let o=Sn(e);this.device.pushErrorScope("out-of-memory");let a=this.device.createTexture({size:{width:n,height:i},format:o.format,usage:ls.TEXTURE_BINDING|ls.COPY_DST|ls.COPY_SRC|(o.storage?ls.STORAGE_BINDING:0)});this.device.popErrorScope().then(h=>{h&&(this.oom=!0)});let u=n*i*o.bytes;this.bytes+=u;let c={id:this.nextId++,tex:a,width:n,height:i,internal:e,bytes:u};return this.live.add(c),s&&this.upload(c,{x:0,y:0,width:n,height:i},s,!0),c}write(e,n,i){this.flushQueueUsing(e),this.upload(e,n,i,!this.encoder||this.touched.get(e.id)!==this.generation)}generation=0;touched=new Map;upload(e,n,i,s){this.writers.delete(e.id);let r=Sn(e.internal),o=i.pixels;e.internal===q.RGBA16F&&i.type===q.FLOAT&&(o=bp(new Float32Array(o.buffer,o.byteOffset,n.width*n.height*4)));let a=n.width*r.bytes,u=new Uint8Array(o.buffer,o.byteOffset,a*n.height),c=e.tex;if(s){this.device.queue.writeTexture({texture:c,origin:{x:n.x,y:n.y}},u,{bytesPerRow:a,rowsPerImage:n.height},{width:n.width,height:n.height});return}let h=An(a,256),l=this.device.createBuffer({size:h*n.height,usage:ht.COPY_SRC,mappedAtCreation:!0}),f=new Uint8Array(l.getMappedRange());if(h===a)f.set(u);else for(let p=0;p<n.height;p++)f.set(u.subarray(p*a,(p+1)*a),p*h);l.unmap(),this.endComputePass(),this.touched.set(e.id,this.generation),this.commands().copyBufferToTexture({buffer:l,bytesPerRow:h,rowsPerImage:n.height},{texture:c,origin:{x:n.x,y:n.y}},{width:n.width,height:n.height}),this.transient.push(l)}delete(e){this.flushQueueUsing(e);for(let n of this.groupsByTexture.get(e.id)??[])this.bindGroups.delete(n);this.touched.delete(e.id),this.writers.delete(e.id),this.groupsByTexture.delete(e.id),this.encoder?this.doomed.push(e.tex):e.tex.destroy(),this.live.delete(e)&&(this.bytes-=e.bytes)}toStorage(e){let n=e.width*Sn(e.internal).bytes;if(n%256)return null;let i=n*e.height;this.device.pushErrorScope("out-of-memory");let s=this.device.createBuffer({size:i,usage:ht.STORAGE|ht.COPY_DST});this.device.popErrorScope().then(o=>{o&&(this.oom=!0)}),this.endComputePass(),this.commands().copyTextureToBuffer({texture:e.tex},{buffer:s,bytesPerRow:n},{width:e.width,height:e.height}),this.touched.set(e.id,this.generation),this.bytes+=i;let r={id:this.nextId++,tex:s,width:e.width,height:e.height,internal:Ai,bytes:i};return this.live.add(r),r}storage(e,n,i){this.device.pushErrorScope("out-of-memory");let s=this.device.createBuffer({size:e,usage:ht.STORAGE|ht.COPY_DST});this.device.popErrorScope().then(o=>{o&&(this.oom=!0)}),this.bytes+=e;let r={id:this.nextId++,tex:s,width:n,height:i,internal:Ai,bytes:e};return this.live.add(r),r}canRender(e){return e.length<=this.limits.maxDrawBuffers&&e.every(n=>Hr[n]?.storage===!0)}outOfMemory(){return this.oom||this.lost}zero(e){if(!Hr[e.internal]?.storage)return;let i=/uint|sint/.test(Sn(e.internal).format)?e.internal===q.RGBA8I?"ivec4":"uvec4":"vec4",s=this.program(`#version 300 es
precision highp float;
out ${i} o;
void main() { o = ${i}(0); }`);this.run({program:s,inputs:{},output:e})}commands(){return this.encoder??=this.device.createCommandEncoder()}endComputePass(){this.flushQueue(),this.computePass?.end(),this.computePass=null,this.boundPipeline=null}boundPipeline=null;timed(e){this.endComputePass(),this.queryNames.length>=2048&&this.submit(),this.querySet??=this.device.createQuerySet({type:"timestamp",count:4096});let n=this.queryNames.length;this.queryNames.push(e),this.computePass=this.commands().beginComputePass({timestampWrites:{querySet:this.querySet,beginningOfPassWriteIndex:2*n,endOfPassWriteIndex:2*n+1}})}resolveTimestamps(){let e=this.queryNames.length;if(!e||!this.querySet||!this.encoder)return;let n=this.queryNames;this.queryNames=[];let i=this.device.createBuffer({size:16*e,usage:ht.QUERY_RESOLVE|ht.COPY_SRC}),s=this.device.createBuffer({size:16*e,usage:ht.MAP_READ|ht.COPY_DST});return this.encoder.resolveQuerySet(this.querySet,0,2*e,i,0),this.encoder.copyBufferToBuffer(i,0,s,0,16*e),this.transient.push(i),()=>this.profiling.push(s.mapAsync(Cu).then(()=>{let r=new BigUint64Array(s.getMappedRange());n.forEach((o,a)=>{let u=this.profile?.get(o)??{ms:0,n:0};u.ms+=Number(r[2*a+1]-r[2*a])/1e6,u.n++,this.profile?.set(o,u)}),s.destroy()}))}async profiled(){this.flush();let e=this.profiling.length,n=0;return this.profiling.forEach(i=>{i.then(()=>n++,()=>n++)}),await Promise.race([Promise.allSettled(this.profiling),new Promise(i=>setTimeout(i,3e3))]),n<e&&this.errors.push(`${e-n} of ${e} profiled submissions never reported`),this.profiling=[],this.profile}computePassFor(e){if(!e||this.dryRun)return t.noPass;!this.computePass&&this.profile&&t.coarse&&this.device.features.has("timestamp-query")&&this.timed("busy");let n=this.computePass??=this.commands().beginComputePass();return this.boundPipeline!==e&&(n.setPipeline(e),this.boundPipeline=e),n}run(e){if(this.lost)throw new ae("The GPU device was lost.");if(e.name&&this.skip.has(e.name))return;if("native"in e.program)return this.runNative(e,e.program);let n=e.program,i=Array.isArray(e.output)?e.output:[e.output],s=e.rect??{x:0,y:0,width:i[0].width,height:i[0].height};if(s.width<=0||s.height<=0)return;let r=this.variant(n,i,e.inputs,s.width,s.height);if(r.t.samplers.length>this.limits.maxTextureUnits)throw new ae(`This GPU reads ${this.limits.maxTextureUnits} textures in a pass; one needs ${r.t.samplers.length}.`);let o=r.t.samplers.map(({name:p})=>{let d=e.inputs[p];if(!d)throw new ae(`Pass is missing input ${p}.`);if(i.some(m=>m.tex===d.tex))throw new ae(`Pass reads and writes ${p}.`);return d});for(let[p,d]of Object.entries(e.uniforms??{}))n.values.set(p,d);for(let p of o)this.touched.set(p.id,this.generation);for(let p of i)this.touched.set(p.id,this.generation),this.writers.set(p.id,n);let a=this.uniformBlock(n,r);this.passes++,this.trace?.push(`${e.name??""}(${r.t.samplers.map(p=>p.name).join(",")})`);let u=Math.max(1,Math.floor(Math.min(this.maxFragmentsPerDraw,this.maxReadsPerDraw/Math.max(1,e.work??1))/s.width)),c=e.name&&this.repeat.has(e.name)?this.repeatTimes:1;if(t.merge&&this.phase==="decode"&&c===1&&u>=s.height&&r.t.lanes===1&&s.width*s.height<=65536&&!(this.profile&&!t.coarse)){this.queue({v:r,inputs:o,outputs:i,block:a,rect:s});return}this.flushQueue();let h=this.bindGroup(r,o,i),[l,f]=r.workgroup;for(let p=0;p<c;p++)for(let d=s.y;d<s.y+s.height;d+=u){let m=Math.min(u,s.y+s.height-d),g=this.pushUniforms(a,s.x,d,s.width,m);this.profile&&!t.coarse&&this.device.features.has("timestamp-query")&&this.timed(`${e.name??""} ${s.width}x${m}`);let w=this.computePassFor(this.pipelineOf(r));if(w.setBindGroup(0,h,[g]),this.markGpuWork(),r.t.lanes>1?w.dispatchWorkgroups(Math.ceil(s.width/f),m):w.dispatchWorkgroups(Math.ceil(s.width/l),Math.ceil(m/f)),this.draws++,this.drawTrace){let v=`${e.name??""}`;this.drawTrace.set(v,(this.drawTrace.get(v)??0)+1)}}}static merge=!0;static unroll=0;queued=[];mergedPipelines=new Map;queue(e){let n=this.queued;if(n.length){let i=n[0],s=i.outputs.length===e.outputs.length&&i.outputs.every((u,c)=>u===e.outputs[c]),r=s&&e.inputs.some(u=>e.outputs.includes(u)),o=n.some(u=>u.rect.x<e.rect.x+e.rect.width&&e.rect.x<u.rect.x+u.rect.width&&u.rect.y<e.rect.y+e.rect.height&&e.rect.y<u.rect.y+u.rect.height),a=n.reduce((u,c)=>u+c.inputs.length,e.inputs.length);(!s||r||o||n.length>=8||a>this.limits.maxTextureUnits)&&this.flushQueue()}this.queued.push(e)}flushQueueUsing(e){this.queued.some(n=>n.inputs.includes(e)||n.outputs.includes(e))&&this.flushQueue()}flushQueue(){let e=this.queued;if(!e.length)return;this.queued=[];let n=e.reduce((u,c)=>u+An(c.block.byteLength,this.uniformAlign),0);An(this.ringUsed,this.uniformAlign)+n>this.ring.byteLength&&this.submit();let i=null;if(e.length>1)try{i=this.merged(e)}catch(u){this.errors.push(`merge: ${u.message}`)}if(!i){for(let u of e){let c=this.pushUniforms(u.block,u.rect.x,u.rect.y,u.rect.width,u.rect.height),h=this.computePassFor(this.pipelineOf(u.v));h.setBindGroup(0,this.bindGroup(u.v,u.inputs,u.outputs),[c]),this.markGpuWork();let[l,f]=u.v.workgroup;h.dispatchWorkgroups(Math.ceil(u.rect.width/l),Math.ceil(u.rect.height/f)),this.draws++}return}let s=e.map(u=>this.pushUniforms(u.block,u.rect.x,u.rect.y,u.rect.width,u.rect.height)),r=`m${i.id}|${e.map(u=>u.inputs.map(c=>c.id).join(",")).join("|")}|${e[0].outputs.map(u=>u.id).join(",")}`,o=this.bindGroups.get(r);if(!o){let u=[],c=0;for(let h of e){u.push({binding:c++,resource:{buffer:this.uniformBuffer,size:h.v.t.uniformBytes}});for(let l of h.inputs)u.push({binding:c++,resource:l.tex.createView()})}for(let h of e[0].outputs)u.push({binding:c++,resource:h.tex.createView()});o=this.device.createBindGroup({layout:i.layout,entries:u}),this.bindGroups.set(r,o);for(let h of[...e.flatMap(l=>l.inputs),...e[0].outputs]){let l=this.groupsByTexture.get(h.id);l||this.groupsByTexture.set(h.id,l=new Set),l.add(r)}}let a=this.computePassFor(i.pipeline);a.setBindGroup(0,o,s),this.markGpuWork(),a.dispatchWorkgroups(e.reduce((u,c)=>u+Math.ceil(c.rect.width*c.rect.height/64),0)),this.draws++}merged(e){let n=e.map(l=>l.v.id).join(","),i=this.mergedPipelines.get(n);if(i!==void 0)return i;this.mergedPipelines.set(n,null);let s=performance.now(),r=[],o=[],a=[],u=0;e.forEach((l,f)=>{let p=this.programOf(l.v),d=Wr(p.shader,{outputs:l.v.formats,rgba4:l.v.rgba4,workgroup:[64,1],unroll:l.v.unroll,embed:{prefix:`m${f}_`,binding:u}}),m=d.embedded;r.push(d.code),o.push({binding:u,visibility:At,buffer:{type:"uniform",hasDynamicOffset:!0,minBindingSize:d.uniformBytes}}),d.samplers.forEach((w,v)=>o.push({binding:u+1+v,visibility:At,texture:{sampleType:w.kind==="u"?"uint":w.kind==="i"?"sint":"unfilterable-float"}})),u+=1+d.samplers.length;let g=m.uniforms;a.push("  {",`    let n = ${g}.rect.z * ${g}.rect.w;`,"    let groups = (n + 63u) / 64u;","    if (g < groups) {","      let i = g * 64u + l;","      if (i >= n) { return; }",`      let p = vec2<u32>(${g}.rect.x + i % ${g}.rect.z, ${g}.rect.y + i / ${g}.rect.z);`,"      fc = vec4<f32>(vec2<f32>(p) + 0.5, 0.0, 1.0);",`      ${m.main}();`,...m.outputs.map((w,v)=>`      textureStore(out${v}, p, ${w.name});`),"      return;","    }","    g -= groups;","  }")}),e[0].v.formats.forEach((l,f)=>{r.push(`@group(0) @binding(${u+f}) var out${f}: texture_storage_2d<${l}, write>;`),o.push({binding:u+f,visibility:At,storageTexture:{access:"write-only",format:l}})}),r.push("var<private> fc: vec4<f32>;","@compute @workgroup_size(64)","fn main(@builtin(workgroup_id) w: vec3<u32>, @builtin(local_invocation_index) l: u32) {","  var g = w.x;",...a,"}");let c=this.device.createBindGroupLayout({entries:o}),h=this.nextVariant++;return this.device.createComputePipelineAsync({layout:this.device.createPipelineLayout({bindGroupLayouts:[c]}),compute:{module:this.device.createShaderModule({code:r.join(`
`)}),entryPoint:"main"}}).then(l=>{this.lost||this.mergedPipelines.set(n,{pipeline:l,layout:c,id:h})},l=>this.errors.push(`merge: ${l.message}`)),this.count(`merged ${n}`,performance.now()-s),null}programOf(e){for(let n of this.programs.values())for(let i of n.variants.values())if(i===e)return n;throw new Error("A variant without its program.")}bindGroup(e,n,i){let s=`${e.id}|${n.map(a=>a.id).join(",")}|${i.map(a=>a.id).join(",")}`,r=this.bindGroups.get(s);if(r)return r;let o=[{binding:0,resource:{buffer:this.uniformBuffer,size:e.t.uniformBytes}}];n.forEach((a,u)=>o.push({binding:u+1,resource:a.tex.createView()})),i.forEach((a,u)=>o.push({binding:n.length+1+u,resource:a.tex.createView()})),r=this.device.createBindGroup({layout:e.layout,entries:o}),this.bindGroups.set(s,r);for(let a of[...n,...i]){let u=this.groupsByTexture.get(a.id);u||this.groupsByTexture.set(a.id,u=new Set),u.add(s)}return r}uniformBlock(e,n){let i=new ArrayBuffer(n.t.uniformBytes),s=new Int32Array(i),r=new Float32Array(i),o=new Uint32Array(i);for(let[a,{type:u,offset:c}]of n.t.uniforms){let h=e.values.get(a);if(h===void 0)continue;let l=c/4,f=u.startsWith("i")?"i":u.startsWith("u")?"u":"f",p=(d,m)=>{f==="i"?s[l+d]=m:f==="u"?o[l+d]=m:r[l+d]=m};typeof h=="number"?p(0,h):Array.isArray(h)?h.forEach((d,m)=>p(m,d)):"int"in h?p(0,h.int):"ivec4"in h?h.ivec4.forEach((d,m)=>p(m,d)):Array.from(h.ivec4s).forEach((d,m)=>p(m,d))}return new Uint8Array(i)}pushUniforms(e,n,i,s,r){let o=An(this.ringUsed,this.uniformAlign);o+e.byteLength>this.ring.byteLength&&(this.submit(),o=0),this.ring.set(e,o);let a=new Uint32Array(this.ring.buffer,o,4);return a[0]=n,a[1]=i,a[2]=s,a[3]=r,this.ringUsed=o+e.byteLength,o}submit(){if(this.endComputePass(),!this.encoder)return;let e=this.resolveTimestamps();this.ringUsed>0&&this.device.queue.writeBuffer(this.uniformBuffer,0,this.ring,0,An(this.ringUsed,4)),this.device.queue.submit([this.encoder.finish()]),e?.(),this.encoder=null,this.generation++,this.ringUsed=0;for(let n of this.transient)n.destroy();this.transient=[];for(let n of this.doomed)n.destroy();this.doomed=[]}flush(){this.submit(),this.submitGpuWork()}minBandRows(e){return Math.ceil(65536/e)}fence(){this.submit();let e={done:!1,promise:Promise.resolve()};return e.promise=this.device.queue.onSubmittedWorkDone().then(()=>{e.done=!0}),e}fenceReady(e){return e.done}deleteFence(){}async pace(e,n=!1,i=0,s=0){if(!this.deferPipelines)return super.pace(e,n,i,s)}async wait(e,n=this.submissionBudget,i=performance.now()){if(!this.deferPipelines){if(this.lost)throw new ae("The GPU device was lost.");if(!(!e||e.done)){n.waiting(i);try{await e.promise}finally{n.completed(performance.now())}if(this.lost)throw new ae("The GPU device was lost.")}}}readBack(){return!1}read(e,n={x:0,y:0,width:e.width,height:e.height}){return this.readStart(e,n)()}readNow(e,n={x:0,y:0,width:e.width,height:e.height}){return this.read(e,n)}copyOut(e,n){let i=Sn(e.internal),s=n.width*i.bytes,r=An(s,256),o=this.device.createBuffer({size:r*n.height,usage:ht.MAP_READ|ht.COPY_DST});this.endComputePass(),this.commands().copyTextureToBuffer({texture:e.tex,origin:{x:n.x,y:n.y}},{buffer:o,bytesPerRow:r,rowsPerImage:n.height},{width:n.width,height:n.height}),this.submit(),this.submitGpuWork();let a=o.mapAsync(Cu);return a.catch(()=>{}),{buffer:o,bytes:async c=>{await a;let h=new Uint8Array(o.getMappedRange());if(r===s)c.set(h.subarray(0,c.byteLength));else for(let l=0;l<n.height;l++)c.set(h.subarray(l*r,l*r+s),l*s);o.unmap()}}}readStart(e,n={x:0,y:0,width:e.width,height:e.height}){if(e.internal!==q.RGBA32F)throw new Error(`Can't read back a texture of format ${e.internal} as floats.`);let i=new Float32Array(n.width*n.height*4);if(this.deferPipelines)return Object.assign(async()=>i,{cancel:()=>{}});let{buffer:s,bytes:r}=this.copyOut(e,n),o=this.submissionBudget,a=performance.now(),u=!1,c=()=>{u||(u=!0,s.destroy())};return Object.assign(async()=>{if(u)throw new Error("This read was cancelled.");o.waiting(a);try{await r(new Uint8Array(i.buffer))}finally{o.completed(performance.now()),c()}if(this.lost)throw new ae("The GPU device was lost.");return i},{cancel:c})}async readBytes(e){if(this.deferPipelines)return new Uint8Array(e.width*e.height*16);if(e.internal!==q.RGBA32UI&&e.internal!==q.RGBA32F)throw new Error(`Can't read back a texture of format ${e.internal}.`);let n=new Uint8Array(e.width*e.height*16),{buffer:i,bytes:s}=this.copyOut(e,{x:0,y:0,width:e.width,height:e.height});try{await s(n)}finally{i.destroy()}return n}dispose(){this.queued=[],this.computePass=null,this.encoder=null;for(let e of[...this.live])this.delete(e);for(let e of this.doomed)e.destroy();for(let e of this.transient)e.destroy();this.doomed=[],this.transient=[],this.programs.clear(),this.bindGroups.clear(),this.uniformBuffer.destroy(),this.paced.length=0,this.device.destroy(),this.lost=!0}async disposePaced(){try{let e=0;for(let n of[...this.live]){if(this.lost)break;this.delete(n),e+=n.bytes,e>=64*2**20&&(await this.finish(),e=0)}}finally{this.dispose()}}},kp=[Hr,Sn,ht,ls,Ai,At,Cu,An,bp,Yn];var Yu={};xu(Yu,{FLASH_KEYS:()=>hs,NATIVE_CODE:()=>kv,attentionPrep:()=>Bu,bufferDequant:()=>ju,bufferMatvec:()=>Xr,bufferPairMatmul:()=>Qu,bufferPairs:()=>Gu,chunkArgmax:()=>Qr,chunkMax:()=>Lu,expandedHead:()=>Ou,flashChunks:()=>zu,flashCombine:()=>Ku,flashFits:()=>Vr,fusedAdd:()=>Pu,linChunkLoop:()=>Hu,linRecurrence:()=>Wu,promptConv:()=>Du,promptMatmul:()=>Uu,promptMatmulBuffer:()=>Vu,promptPrep:()=>Iu,q4WordHead:()=>Nu,streamSite:()=>Xu,streamSiteFits:()=>Yr,wordHead:()=>qu});function Pu(t){let e=t.y??"split",n=e==="quad"?4:e==="pair"?2:1,i=Math.max(t.slices??1,1),s=t.texels/2;if(!Number.isInteger(s)||s<1)throw new Error(`No fused add for ${t.texels} texels.`);let r=256;for(;s%r;)r>>=1;let o=s/r,a=[{name:"uH",kind:"f"},{name:"uY",kind:e==="split"?"f":"u"},...e==="quad"?[{name:"uY_B",kind:"u"}]:[],...t.normed?[{name:"uNorm",kind:"f"}]:[],...t.next?[{name:"uNext",kind:"f"}]:[]],u=w=>a.findIndex(v=>v.name===w)+1,c=a.length+1,h=Array.from({length:o},(w,v)=>v),l=Array.from({length:n},(w,v)=>v),f=n===1?"f32":`vec${n}<f32>`,p=(w,v)=>n===1?w:`${w}[${v}]`,d=w=>`${f}(${l.map(v=>h.map(x=>`dot(${w}a${x}_${v}, ${w}a${x}_${v}) + dot(${w}b${x}_${v}, ${w}b${x}_${v})`).join(" + ")).join(", ")})`,m=w=>l.map(v=>n===1?w(v):`  if (m${v} < end) {
${w(v)}
  }`).join(`
`);return{code:`
struct U { rect: vec4<u32>, split: i32, parts: i32, eps: f32, base: i32, stride: i32 }
@group(0) @binding(0) var<uniform> u: U;
@group(0) @binding(${u("uH")}) var tH: texture_2d<f32>;
@group(0) @binding(${u("uY")}) var tY: texture_2d<${e==="split"?"f32":"u32"}>;
${e==="quad"?`@group(0) @binding(${u("uY_B")}) var tYB: texture_2d<u32>;`:""}
${t.normed?`@group(0) @binding(${u("uNorm")}) var tNorm: texture_2d<f32>;`:""}
${t.next?`@group(0) @binding(${u("uNext")}) var tNext: texture_2d<f32>;`:""}
@group(0) @binding(${c}) var out0: texture_storage_2d<rgba32float, write>;
${t.next?`@group(0) @binding(${c+1}) var out1: texture_storage_2d<rgba32uint, write>;`:""}
var<workgroup> red: array<${f}, ${r}>;
fn total(v: ${f}, l: u32) -> ${f} {
  red[l] = v;
  workgroupBarrier();
  for (var s = ${r>>1}u; s > 0u; s >>= 1u) {
    if (l < s) { red[l] += red[l + s]; }
    workgroupBarrier();
  }
  let t = red[0];
  workgroupBarrier();
  return t;
}
fn lo(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.x), unpack2x16float(v.y)); }
fn hi(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.z), unpack2x16float(v.w)); }
/* Texel x of y for the tokens of its row q. */
struct Y { ${l.map(w=>`t${w}: vec4<f32>`).join(", ")} }
fn y(x: i32, q: i32) -> Y {
  var r = Y();
${e==="split"?"  for (var k = 0; k < u.split; k++) { r.t0 += textureLoad(tY, vec2<i32>(x, q * u.split + k), 0); }":`  for (var k = 0; k < ${i}; k++) {
    let at = vec2<i32>(x, q + k * u.stride);
    let a = textureLoad(tY, at, 0);
    r.t0 += lo(a);
    r.t1 += hi(a);${e==="quad"?`
    let b = textureLoad(tYB, at, 0);
    r.t2 += lo(b);
    r.t3 += hi(b);`:""}
  }`}
  return r;
}
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let x = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let z = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(x.xy), pack2x16float(x.zw), pack2x16float(z.xy), pack2x16float(z.zw));
}
@compute @workgroup_size(${r})
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let q = i32(u.rect.y) / ${n} + i32(w.x);
  let end = i32(u.rect.y + u.rect.w);
${l.map(w=>`  let m${w} = ${n} * q + ${w};`).join(`
`)}
  let j0 = i32(l) * ${o};
${h.map(w=>`  let xa${w} = 2 * (j0 + ${w});
  let xb${w} = xa${w} + 1;
  let Ya${w} = y(xa${w}, q);
  let Yb${w} = y(xb${w}, q);
${l.map(v=>`  let ya${w}_${v} = Ya${w}.t${v};
  let yb${w}_${v} = Yb${w}.t${v};`).join(`
`)}`).join(`
`)}
${t.normed?`  let rs = inverseSqrt(total(${d("y")}, l) / ${t.texels*4}.0 + u.eps);
${h.map(w=>`  let na${w} = textureLoad(tNorm, vec2<i32>(xa${w}, 0), 0);
  let nb${w} = textureLoad(tNorm, vec2<i32>(xb${w}, 0), 0);
${l.map(v=>`  let va${w}_${v} = textureLoad(tH, vec2<i32>(xa${w}, m${v}), 0) + ya${w}_${v} * ${p("rs",v)} * na${w};
  let vb${w}_${v} = textureLoad(tH, vec2<i32>(xb${w}, m${v}), 0) + yb${w}_${v} * ${p("rs",v)} * nb${w};`).join(`
`)}`).join(`
`)}`:h.map(w=>l.map(v=>`  let va${w}_${v} = textureLoad(tH, vec2<i32>(xa${w}, m${v}), 0) + ya${w}_${v};
  let vb${w}_${v} = textureLoad(tH, vec2<i32>(xb${w}, m${v}), 0) + yb${w}_${v};`).join(`
`)).join(`
`)}
${m(w=>h.map(v=>`  textureStore(out0, vec2<i32>(xa${v}, m${w}), va${v}_${w});
  textureStore(out0, vec2<i32>(xb${v}, m${w}), vb${v}_${w});`).join(`
`))}
  let sum = total(${d("v")}, l);
  // (Every column the next norm sums: fewer threads than those take several each.)
  for (var c = i32(l); c < u.parts; c += ${r}) {
${m(w=>`    textureStore(out0, vec2<i32>(${t.texels} + c, m${w}), select(vec4<f32>(0.0), vec4<f32>(${p("sum",w)}, 0.0, 0.0, 0.0), c == 0));`)}
  }
${t.next?`${h.map(w=>`  let ta${w} = textureLoad(tNext, vec2<i32>(xa${w}, 0), 0) * ${1/32};
  let tb${w} = textureLoad(tNext, vec2<i32>(xb${w}, 0), 0) * ${1/32};`).join(`
`)}
${m(w=>h.map(v=>`  textureStore(out1, vec2<i32>(u.base + j0 + ${v}, m${w}), h2(va${v}_${w} * ta${v}, vb${v}_${w} * tb${v}));`).join(`
`))}`:""}
}
`,inputs:a,uniforms:[{name:"uSplitIn",type:"int"},{name:"uParts",type:"int"},{name:"uEps",type:"float"},{name:"uBase",type:"int"},{name:"uSliceStride",type:"int"}],groups:w=>[Math.ceil(w.height/n),1]}}function qu(t){let e=[{name:"uA",kind:"u"},{name:"uW",kind:"u"},{name:"uS",kind:"f"},...t.prescaled?[{name:"uR",kind:"f"}]:[]],n="xyzw",i=32*t.kbSlice,s="unpack4x8unorm",r=a=>`      {
${t.ordered?`        let t = wx + sb * 52 + 4 + q * 12 + ${a*3};
        let QA = textureLoad(tW, vec2<i32>(t, gr), 0);
        let QB = textureLoad(tW, vec2<i32>(t + 1, gr), 0);
        let QH = textureLoad(tW, vec2<i32>(t + 2, gr), 0);`:`        let t = wx + (sb * 4 + ${a}) * 13;
        let QA = textureLoad(tW, vec2<i32>(t + qa, gr), 0);
        let QB = textureLoad(tW, vec2<i32>(t + qa + 2, gr), 0);
        let QH = textureLoad(tW, vec2<i32>(t + qh, gr), 0);`}
        let SS = select(S${a}.zw, S${a}.xy, n == 0);
        var p = vec4<f32>(0.0);
${[0,1,2,3].map(u=>`        p += vec4<f32>(dot(${s}(q6g0(QA.${n[u]}, QH.${n[u]})), A${u}0), dot(${s}(q6g1(QB.${n[u]}, QH.${n[u]})), A${u}1), dot(${s}(q6g2(QA.${n[u]}, QH.${n[u]})), A${u}2), dot(${s}(q6g3(QB.${n[u]}, QH.${n[u]})), A${u}3));`).join(`
`)}
        p = 255.0 * p - 32.0 * sA;
        P.${n[a]} += dot(p, vec4<f32>(sc8w(SS.x, b0), sc8w(SS.x, b2), sc8w(SS.y, b0), sc8w(SS.y, b2)));
      }`;return{code:`
struct Uni { rect: vec4<u32>, kb: i32, h: i32, rowTexels: i32, g: i32, outW: i32, logitRows: i32, kbSlice: i32, rows: i32, aOff: i32, rowA0: i32, rOff: i32, parts: i32, texels: i32, eps: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tA: texture_2d<u32>;
@group(0) @binding(2) var tW: texture_2d<u32>;
@group(0) @binding(3) var tS: texture_2d<f32>;
${t.prescaled?"@group(0) @binding(4) var tR: texture_2d<f32>;":""}
@group(0) @binding(${e.length+1}) var out0: texture_storage_2d<rgba32float, write>;
var<workgroup> act: array<vec4<u32>, ${i}>;
fn q6g0(a: u32, h: u32) -> u32 { return (a & 0x0F0F0F0Fu) | ((h & 0x03030303u) << 4u); }
fn q6g1(b: u32, h: u32) -> u32 { return (b & 0x0F0F0F0Fu) | ((h & 0x0C0C0C0Cu) << 2u); }
fn q6g2(a: u32, h: u32) -> u32 { return ((a >> 4u) & 0x0F0F0F0Fu) | (h & 0x30303030u); }
fn q6g3(b: u32, h: u32) -> u32 { return ((b >> 4u) & 0x0F0F0F0Fu) | ((h >> 2u) & 0x30303030u); }
fn sc8w(w: u32, b: u32) -> f32 { return f32(bitcast<i32>(w << (24u - 8u * b)) >> 24u); }
fn lo(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.x), unpack2x16float(w.y)); }
fn hi(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.z), unpack2x16float(w.w)); }
@compute @workgroup_size(64)
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let x = i32(u.rect.x + w.x * 64u + l);
  var y = i32(u.rect.y + w.y);
  var m = y / u.logitRows;
  y -= m * u.logitRows;
${t.split?`  let slice = m / u.rows;
  m -= slice * u.rows;
  let sb0 = slice * u.kbSlice;
  let sb1 = min(u.kb, sb0 + u.kbSlice);`:`  let sb0 = 0;
  let sb1 = u.kb;`}
  let row = ${t.prescaled?"u.rowA0 + m":"m"};
  // The slice's activations, once for the workgroup.
  let count = (sb1 - sb0) * 32;
  for (var i = i32(l); i < count; i += 64) { act[i] = textureLoad(tA, vec2<i32>(u.aOff + sb0 * 32 + i, row), 0); }
  workgroupBarrier();
  let g = y * u.outW + x;
  var o = vec4<f32>(0.0);
  if (g < u.g && x < i32(u.rect.x + u.rect.z)) {
    let col = g / u.h;
    let gr = g - col * u.h;
    let wx = col * u.rowTexels;
    let sx = col * u.kb;
    var acc = vec4<f32>(0.0);
    for (var sb = sb0; sb < sb1; sb++) {
      let d = textureLoad(tS, vec2<i32>(sx + sb, gr), 0);
      let S0 = textureLoad(tW, vec2<i32>(${t.ordered?"wx + sb * 52 + 0":"wx + (sb * 4) * 13 + 12"}, gr), 0);
      let S1 = textureLoad(tW, vec2<i32>(${t.ordered?"wx + sb * 52 + 1":"wx + (sb * 4 + 1) * 13 + 12"}, gr), 0);
      let S2 = textureLoad(tW, vec2<i32>(${t.ordered?"wx + sb * 52 + 2":"wx + (sb * 4 + 2) * 13 + 12"}, gr), 0);
      let S3 = textureLoad(tW, vec2<i32>(${t.ordered?"wx + sb * 52 + 3":"wx + (sb * 4 + 3) * 13 + 12"}, gr), 0);
      var P = vec4<f32>(0.0);
      for (var q = 0; q < 4; q++) {
        let n = (q >> 1u) & 1;
        let hw = q & 1;
        let a0 = (sb - sb0) * 32 + 16 * n + 2 * hw;
${[0,1].flatMap(a=>[0,1,2,3].map(u=>`        let u${a}${u} = act[a0 + ${4*u+a}]; let A${2*a}${u} = lo(u${a}${u}); let A${2*a+1}${u} = hi(u${a}${u});`)).join(`
`)}
        let qa = 4 * n + hw;
        let qh = 8 + 2 * n + hw;
        let b0 = u32(hw);
        let b2 = u32(hw + 2);
        let one = vec4<f32>(1.0);
        let sA = vec4<f32>(${[0,1,2,3].map(a=>`dot(A0${a} + A1${a} + A2${a} + A3${a}, one)`).join(", ")});
${[0,1,2,3].map(r).join(`
`)}
      }
      acc += d * P;
    }
${t.prescaled?`    var s = vec4<f32>(0.0);
    for (var p = 0; p < u.parts; p++) { s += textureLoad(tR, vec2<i32>(u.rOff + p, u.rowA0 + m), 0); }
    o = acc * (inverseSqrt(dot(s, vec4<f32>(1.0)) / f32(u.texels * 4) + u.eps) * 32.0);`:"    o = acc;"}
  }
  if (x < i32(u.rect.x + u.rect.z)) { textureStore(out0, vec2<i32>(x, i32(u.rect.y + w.y)), o); }
}
`,inputs:e,uniforms:["uKb","uH","uRowTexels","uG","uOutW","uLogitRows","uKbSlice","uRows","uAOff","uRowA0","uROff","uParts","uTexels"].map(a=>({name:a,type:"int"})).concat([{name:"uEps",type:"float"}]),groups:a=>[Math.ceil(a.width/64),a.height]}}function Nu(t){let e=[{name:"uA",kind:"u"},{name:"uW",kind:"u"},{name:"uS",kind:"f"},...t.zeros?[{name:"uZ",kind:"u"}]:[],...t.prescaled?[{name:"uR",kind:"f"}]:[]],n=4*t.kbSlice,i="xyzw",s=a=>`      {
        let W = textureLoad(tW, vec2<i32>(wx + kb * 4 + ${a}, gr), 0);
        b.${i[a]} = dot(nib(W.x, 0u), A0) + dot(nib(W.y, 0u), A1) + dot(nib(W.z, 0u), A2) + dot(nib(W.w, 0u), A3)
          + dot(nib(W.x, 4u), A4) + dot(nib(W.y, 4u), A5) + dot(nib(W.z, 4u), A6) + dot(nib(W.w, 4u), A7);
      }`,r=4;return{code:`
struct Uni { rect: vec4<u32>, kb: i32, h: i32, rowTexels: i32, g: i32, outW: i32, logitRows: i32, kbSlice: i32, rows: i32, aOff: i32, rowA0: i32, rOff: i32, parts: i32, texels: i32, eps: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tA: texture_2d<u32>;
@group(0) @binding(2) var tW: texture_2d<u32>;
@group(0) @binding(3) var tS: texture_2d<f32>;
${t.zeros?`@group(0) @binding(${r++}) var tZ: texture_2d<u32>;`:""}
${t.prescaled?`@group(0) @binding(${r++}) var tR: texture_2d<f32>;`:""}
@group(0) @binding(${e.length+1}) var out0: texture_storage_2d<rgba32float, write>;
var<workgroup> act: array<vec4<u32>, ${n}>;
// The 4 bytes' nibbles at bit s, as n / 255.
fn nib(q: u32, s: u32) -> vec4<f32> { return unpack4x8unorm((q >> s) & 0x0F0F0F0Fu); }
fn lo(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.x), unpack2x16float(w.y)); }
fn hi(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.z), unpack2x16float(w.w)); }
@compute @workgroup_size(64)
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let x = i32(u.rect.x + w.x * 64u + l);
  var y = i32(u.rect.y + w.y);
  var m = y / u.logitRows;
  y -= m * u.logitRows;
${t.split?`  let slice = m / u.rows;
  m -= slice * u.rows;
  let kb0 = slice * u.kbSlice;
  let kb1 = min(u.kb, kb0 + u.kbSlice);`:`  let kb0 = 0;
  let kb1 = u.kb;`}
  let row = ${t.prescaled?"u.rowA0 + m":"m"};
  let count = (kb1 - kb0) * 4;
  for (var i = i32(l); i < count; i += 64) { act[i] = textureLoad(tA, vec2<i32>(u.aOff + kb0 * 4 + i, row), 0); }
  workgroupBarrier();
  let g = y * u.outW + x;
  var o = vec4<f32>(0.0);
  if (g < u.g && x < i32(u.rect.x + u.rect.z)) {
    let col = g / u.h;
    let gr = g - col * u.h;
    let wx = col * u.rowTexels;
    let sx = col * u.kb;
    var acc = vec4<f32>(0.0);
    for (var kb = kb0; kb < kb1; kb++) {
      let a = (kb - kb0) * 4;
      let u0 = act[a]; let u1 = act[a + 1]; let u2 = act[a + 2]; let u3 = act[a + 3];
      let A0 = lo(u0); let A1 = hi(u0); let A2 = lo(u1); let A3 = hi(u1);
      let A4 = lo(u2); let A5 = hi(u2); let A6 = lo(u3); let A7 = hi(u3);
      let sa = dot(A0 + A1 + A2 + A3 + A4 + A5 + A6 + A7, vec4<f32>(1.0));
      let d = textureLoad(tS, vec2<i32>(sx + kb, gr), 0);
      let z = ${t.zeros?"vec4<f32>(textureLoad(tZ, vec2<i32>(sx + kb, gr), 0))":"vec4<f32>(8.0)"};
      var b = vec4<f32>(0.0);
${[0,1,2,3].map(s).join(`
`)}
      acc += d * (255.0 * b - z * sa);
    }
${t.prescaled?`    var s = vec4<f32>(0.0);
    for (var p = 0; p < u.parts; p++) { s += textureLoad(tR, vec2<i32>(u.rOff + p, u.rowA0 + m), 0); }
    o = acc * (inverseSqrt(dot(s, vec4<f32>(1.0)) / f32(u.texels * 4) + u.eps) * 32.0);`:"    o = acc;"}
  }
  if (x < i32(u.rect.x + u.rect.z)) { textureStore(out0, vec2<i32>(x, i32(u.rect.y + w.y)), o); }
}
`,inputs:e,uniforms:["uKb","uH","uRowTexels","uG","uOutW","uLogitRows","uKbSlice","uRows","uAOff","uRowA0","uROff","uParts","uTexels"].map(a=>({name:a,type:"int"})).concat([{name:"uEps",type:"float"}]),groups:a=>[Math.ceil(a.width/64),a.height]}}function Ou(t){let e=[{name:"uA",kind:"u"},{name:"uW",kind:"u"},{name:"uS",kind:"f"},...t.prescaled?[{name:"uR",kind:"f"}]:[]],n=t.wg;return{code:`
struct Uni { rect: vec4<u32>, kb: i32, h: i32, rowTexels: i32, g: i32, outW: i32, logitRows: i32, kbSlice: i32, rows: i32, aOff: i32, rowA0: i32, rOff: i32, parts: i32, texels: i32, eps: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tA: texture_2d<u32>;
@group(0) @binding(2) var tW: texture_2d<u32>;
@group(0) @binding(3) var tS: texture_2d<f32>;
${t.prescaled?"@group(0) @binding(4) var tR: texture_2d<f32>;":""}
@group(0) @binding(${e.length+1}) var out0: texture_storage_2d<rgba32float, write>;
fn lo(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.x), unpack2x16float(w.y)); }
fn hi(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.z), unpack2x16float(w.w)); }
@compute @workgroup_size(${n})
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let x = i32(u.rect.x + w.x * ${n}u + l);
  var y = i32(u.rect.y + w.y);
  var m = y / u.logitRows;
  y -= m * u.logitRows;
${t.split?`  let slice = m / u.rows;
  m -= slice * u.rows;
  let sb0 = slice * u.kbSlice;
  let sb1 = min(u.kb, sb0 + u.kbSlice);`:`  let sb0 = 0;
  let sb1 = u.kb;`}
  let row = ${t.prescaled?"u.rowA0 + m":"m"};
  let g = y * u.outW + x;
  var o = vec4<f32>(0.0);
  if (g < u.g && x < i32(u.rect.x + u.rect.z)) {
    let col = g / u.h;
    let gr = g - col * u.h;
    let wx = col * u.rowTexels;
    let sx = col * u.kb;
    var acc = vec4<f32>(0.0);
    for (var sb = sb0; sb < sb1; sb++) {
      let d = textureLoad(tS, vec2<i32>(sx + sb, gr), 0);
      var P = vec4<f32>(0.0);
      for (var q = 0; q < 8; q++) {
        for (var hf = 0; hf < 2; hf++) {
          let a = u.aOff + sb * 32 + q * 4 + hf * 2;
          let a0 = textureLoad(tA, vec2<i32>(a, row), 0);
          let a1 = textureLoad(tA, vec2<i32>(a + 1, row), 0);
          let A0 = lo(a0); let A1 = hi(a0); let A2 = lo(a1); let A3 = hi(a1);
          let c = -32.0 * dot(A0 + A1 + A2 + A3, vec4<f32>(1.0));
          let B0 = A0 * 255.0; let B1 = A1 * 255.0; let B2 = A2 * 255.0; let B3 = A3 * 255.0;
          let t = wx + sb * 64 + q * 8 + hf * 4;
${[0,1,2,3].map(s=>`          {
            let T = textureLoad(tW, vec2<i32>(t + ${s}, gr), 0);
            let s = dot(unpack4x8unorm((T.x >> 6u) & 0x03030303u), vec4<f32>(255.0, 1020.0, 4080.0, 16320.0));
            P.${"xyzw"[s]} += select(s, s - 256.0, s >= 128.0) * (dot(unpack4x8unorm(T.x & 0x3F3F3F3Fu), B0) + dot(unpack4x8unorm(T.y), B1) + dot(unpack4x8unorm(T.z), B2) + dot(unpack4x8unorm(T.w), B3) + c);
          }`).join(`
`)}
        }
      }
      acc += d * P;
    }
${t.prescaled?`    var s = vec4<f32>(0.0);
    for (var p = 0; p < u.parts; p++) { s += textureLoad(tR, vec2<i32>(u.rOff + p, u.rowA0 + m), 0); }
    o = acc * (inverseSqrt(dot(s, vec4<f32>(1.0)) / f32(u.texels * 4) + u.eps) * 32.0);`:"    o = acc;"}
  }
  if (x < i32(u.rect.x + u.rect.z)) { textureStore(out0, vec2<i32>(x, i32(u.rect.y + w.y)), o); }
}
`,inputs:e,uniforms:["uKb","uH","uRowTexels","uG","uOutW","uLogitRows","uKbSlice","uRows","uAOff","uRowA0","uROff","uParts","uTexels"].map(s=>({name:s,type:"int"})).concat([{name:"uEps",type:"float"}]),groups:s=>[Math.ceil(s.width/n),s.height]}}function Bu(t){let e=t.headDim/4,n=[{name:"uQKVG",kind:"f"},{name:"uQNorm",kind:"f"},{name:"uKNorm",kind:"f"},{name:"uRope",kind:"f"}],i=t.heads*e,s=t.kvHeads*e;return{code:`
struct Uni { rect: vec4<u32>, pos: i32, pairTexels: i32, qx0: i32, qRow0: i32, kx0: i32, kRow0: i32, eps: f32, scale: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tP: texture_2d<f32>;
@group(0) @binding(2) var tQN: texture_2d<f32>;
@group(0) @binding(3) var tKN: texture_2d<f32>;
@group(0) @binding(4) var tRope: texture_2d<f32>;
@group(0) @binding(5) var out0: texture_storage_2d<rgba32uint, write>;
var<workgroup> sq: array<vec4<f32>, ${e}>;
var<workgroup> nv: array<vec4<f32>, ${e}>;
fn pf(x: i32) -> vec4<f32> {
  var acc = vec4<f32>(0.0);
  for (var k = 0; k < ${t.split}; k++) { acc += textureLoad(tP, vec2<i32>(x, k), 0); }
  return acc;
}
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let c = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let d = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(c.xy), pack2x16float(c.zw), pack2x16float(d.xy), pack2x16float(d.zw));
}
@compute @workgroup_size(${e})
fn main(@builtin(local_invocation_index) li: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let t = i32(li);
  let unit = i32(w.x);
  let isQ = unit < ${t.heads};
  let isK = !isQ && unit < ${t.heads+t.kvHeads};
  let head = select(select(unit - ${t.heads+t.kvHeads}, unit - ${t.heads}, isK), unit, isQ);
  let base = select(select(${i+s}, ${i}, isK), 0, isQ) + head * ${e};
  let v = pf(base + t);
  sq[t] = v * v;
  workgroupBarrier();
  // (Summed as the GLSL pass sums: texels in order, then the 4 lanes.)
  var s4 = vec4<f32>(0.0);
  for (var i = 0; i < ${e}; i++) { s4 += sq[i]; }
  let inv = inverseSqrt(dot(s4, vec4<f32>(1.0)) / ${t.headDim}.0 + u.eps);
  let n = v * inv * select(textureLoad(tKN, vec2<i32>(t, 0), 0), textureLoad(tQN, vec2<i32>(t, 0), 0), isQ);
  nv[t] = n;
  workgroupBarrier();
  var r = n;
  if (t < 2 * u.pairTexels) {
    let first = t < u.pairTexels;
    let tp = select(t - u.pairTexels, t + u.pairTexels, first);
    let f = select(tp, t, first);
    let p = nv[tp];
    let lo = u.pos & ${t.ropeLow-1};
    let hi = ${t.ropeLow} + (u.pos >> ${Math.log2(t.ropeLow)}u);
    let c1 = textureLoad(tRope, vec2<i32>(f, lo), 0);
    let s1 = textureLoad(tRope, vec2<i32>(${e/2} + f, lo), 0);
    let c2 = textureLoad(tRope, vec2<i32>(f, hi), 0);
    let s2 = textureLoad(tRope, vec2<i32>(${e/2} + f, hi), 0);
    let cs = c1 * c2 - s1 * s2;
    let sn = s1 * c2 + c1 * s2;
    r = select(n * cs + p * sn, n * cs - p * sn, first);
  }
  workgroupBarrier();
  nv[t] = r;
  workgroupBarrier();
  if (isQ) {
    let q = head * ${e} + t;
    textureStore(out0, vec2<i32>(u.qx0 + q % ${t.kvWidth}, u.qRow0 + q / ${t.kvWidth}), bitcast<vec4<u32>>(r * u.scale));
  } else if (t < ${e/2}) {
    if (isK) {
      textureStore(out0, vec2<i32>(u.kx0 + head * ${e/2} + t, u.kRow0), h2(nv[2 * t], nv[2 * t + 1]));
    } else {
      textureStore(out0, vec2<i32>(u.kx0 + ${s/2} + head * ${e/2} + t, u.kRow0), h2(pf(base + 2 * t), pf(base + 2 * t + 1)));
    }
  }
}
`,inputs:n,uniforms:[{name:"uPos0",type:"int"},{name:"uPairTexels",type:"int"},{name:"uQX0",type:"int"},{name:"uQRow0",type:"int"},{name:"uKX0",type:"int"},{name:"uKRow0",type:"int"},{name:"uEps",type:"float"},{name:"uScale",type:"float"}],groups:()=>[t.heads+2*t.kvHeads,1]}}function Du(t){let e=t.y==="quad",n=e?4:2,i=64,s=t.width,r=Math.ceil((s-1)/n),o=r*n;if(s<2||r>i)throw new Error(`No prompt conv for a kernel of ${s}.`);let a=Array.from({length:n},(l,f)=>f),u=[{name:"uBCx",kind:"u"},...e?[{name:"uBCx_B",kind:"u"}]:[],{name:"uState",kind:"f"},{name:"uConv",kind:"f"}],c=l=>u.findIndex(f=>f.name===l)+1;return{code:`
struct Uni { rect: vec4<u32>, dt: i32, stride: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(${c("uBCx")}) var tP: texture_2d<u32>;
${e?`@group(0) @binding(${c("uBCx_B")}) var tPB: texture_2d<u32>;`:""}
@group(0) @binding(${c("uState")}) var tState: texture_2d<f32>;
@group(0) @binding(${c("uConv")}) var tConv: texture_2d<f32>;
@group(0) @binding(${u.length+1}) var outZ: texture_storage_2d<rgba32uint, write>;
@group(0) @binding(${u.length+2}) var outState: texture_storage_2d<rgba32float, write>;
/* B\xB7x of the block's tokens and the ${o} before them: token (block's first - ${o} + i)'s two texels at 2i, 2i + 1. */
var<workgroup> Y: array<vec4<f32>, ${2*(i*n+o)}>;
fn lo(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.x), unpack2x16float(v.y)); }
fn hi(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.z), unpack2x16float(v.w)); }
/* Texel x of row q's tokens (its K-slices added, as pf adds them). */
struct Row { ${a.map(l=>`t${l}: vec4<f32>`).join(", ")} }
fn row(x: i32, q: i32) -> Row {
  var r = Row();
  for (var k = 0; k < ${Math.max(t.slices,1)}; k++) {
    let at = vec2<i32>(x, q + k * u.stride);
    let a = textureLoad(tP, at, 0);
    r.t0 += lo(a);
    r.t1 += hi(a);${e?`
    let b = textureLoad(tPB, at, 0);
    r.t2 += lo(b);
    r.t3 += hi(b);`:""}
  }
  return r;
}
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let c = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let d = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(c.xy), pack2x16float(c.zw), pack2x16float(d.xy), pack2x16float(d.zw));
}
@compute @workgroup_size(${i})
fn main(@builtin(local_invocation_index) li: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let l = i32(li);
  let x = i32(w.x);
  let c0 = 2 * x;
  let rows = i32(u.rect.w);
  // The block's first row of the tensor, and this thread's.
  let q0 = i32(w.y) * ${i};
  let q = q0 + l;
  let m0 = ${n} * q;
  // This row's B, x and C, texels c0 and c0 + 1.
  let B0 = row(c0, q);
  let B1 = row(c0 + 1, q);
  let X0 = row(2 * u.dt + c0, q);
  let X1 = row(2 * u.dt + c0 + 1, q);
  let C0 = row(u.dt + c0, q);
  let C1 = row(u.dt + c0 + 1, q);
${a.map(l=>`  let y0_${l} = B0.t${l} * X0.t${l};
  let y1_${l} = B1.t${l} * X1.t${l};
  Y[2 * (${o} + ${n} * l + ${l})] = y0_${l};
  Y[2 * (${o} + ${n} * l + ${l}) + 1] = y1_${l};`).join(`
`)}
  // The ${o} tokens before the block (its first threads take a row of them each): the batch's, or the state's.
  if (l < ${r}) {
    let qh = q0 - ${r} + l;
    if (qh >= 0) {
      let b0 = row(c0, qh);
      let b1 = row(c0 + 1, qh);
      let x0 = row(2 * u.dt + c0, qh);
      let x1 = row(2 * u.dt + c0 + 1, qh);
${a.map(l=>`      Y[2 * (${n} * l + ${l})] = b0.t${l} * x0.t${l};
      Y[2 * (${n} * l + ${l}) + 1] = b1.t${l} * x1.t${l};`).join(`
`)}
    } else {
${a.map(l=>`      {
        // Token ${n} * qh + ${l} (before the batch): the state's row ${s-1} + it, if it holds it.
        let s = ${s-1} + ${n} * qh + ${l};
        Y[2 * (${n} * l + ${l})] = select(vec4<f32>(0.0), textureLoad(tState, vec2<i32>(c0, s), 0), s >= 0);
        Y[2 * (${n} * l + ${l}) + 1] = select(vec4<f32>(0.0), textureLoad(tState, vec2<i32>(c0 + 1, s), 0), s >= 0);
      }`).join(`
`)}
    }
  }
  workgroupBarrier();
${Array.from({length:s},(l,f)=>`  let w0_${f} = textureLoad(tConv, vec2<i32>(c0, ${f}), 0);
  let w1_${f} = textureLoad(tConv, vec2<i32>(c0 + 1, ${f}), 0);`).join(`
`)}
${a.map(l=>`  if (m0 + ${l} < rows) {
    // Token m0 + ${l}: taps from ${s-1} tokens back to its own (Y's index of token m is ${o} + m - ${n} * q0).
    let at = 2 * (${o} + ${n} * l + ${l} - ${s-1});
    var a0 = vec4<f32>(0.0);
    var a1 = vec4<f32>(0.0);
${Array.from({length:s},(f,p)=>`    a0 = fma(w0_${p}, Y[at + ${2*p}], a0);
    a1 = fma(w1_${p}, Y[at + ${2*p+1}], a1);`).join(`
`)}
    textureStore(outZ, vec2<i32>(x, m0 + ${l}), h2(C0.t${l} * a0, C1.t${l} * a1));
    // The batch's last ${s-1} tokens are the state after it.
    let i = m0 + ${l} - (rows - ${s-1});
    if (i >= 0) {
      textureStore(outState, vec2<i32>(c0, i), y0_${l});
      textureStore(outState, vec2<i32>(c0 + 1, i), y1_${l});
    }
  }`).join(`
`)}
}
`,inputs:u,uniforms:[{name:"uDt",type:"int"},{name:"uSliceStride",type:"int"}],groups:l=>[l.width,Math.ceil(l.height/(i*n))]}}function Iu(t){let e=t.headDim/4;if(e>256||e%2)throw new Error(`No prompt prep for heads of ${t.headDim}.`);let n=t.y==="quad",i=[{name:"uQKVG",kind:"u"},...n?[{name:"uQKVG_B",kind:"u"}]:[],{name:"uQNorm",kind:"f"},{name:"uKNorm",kind:"f"},{name:"uRope",kind:"f"}],s=u=>i.findIndex(c=>c.name===u)+1,r=t.heads*e,o=t.kvHeads*e;return{code:`
struct Uni { rect: vec4<u32>, pos0: i32, pairTexels: i32, stride: i32, ring: i32, kvShift: i32, kvWidth: i32, slot0: i32, eps: f32, scale: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(${s("uQKVG")}) var tP: texture_2d<u32>;
${n?`@group(0) @binding(${s("uQKVG_B")}) var tPB: texture_2d<u32>;`:""}
@group(0) @binding(${s("uQNorm")}) var tQN: texture_2d<f32>;
@group(0) @binding(${s("uKNorm")}) var tKN: texture_2d<f32>;
@group(0) @binding(${s("uRope")}) var tRope: texture_2d<f32>;
@group(0) @binding(${i.length+1}) var outQ: texture_storage_2d<rgba32float, write>;
@group(0) @binding(${i.length+2}) var outKV: texture_storage_2d<rgba32uint, write>;
var<workgroup> sq: array<vec4<f32>, ${e}>;
var<workgroup> nv: array<vec4<f32>, ${e}>;
fn lo(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.x), unpack2x16float(v.y)); }
fn hi(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.z), unpack2x16float(v.w)); }
/* Texel x of token m. */
fn pf(x: i32, m: i32) -> vec4<f32> {
  var acc = vec4<f32>(0.0);
  for (var k = 0; k < ${Math.max(t.slices,1)}; k++) {
    let at = vec2<i32>(x, (m >> ${n?2:1}u) + k * u.stride);
${n?`    var t: vec4<u32>;
    if (((m >> 1u) & 1) == 1) { t = textureLoad(tPB, at, 0); } else { t = textureLoad(tP, at, 0); }`:"    let t = textureLoad(tP, at, 0);"}
    acc += select(lo(t), hi(t), (m & 1) == 1);
  }
  return acc;
}
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let c = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let d = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(c.xy), pack2x16float(c.zw), pack2x16float(d.xy), pack2x16float(d.zw));
}
@compute @workgroup_size(${e})
fn main(@builtin(local_invocation_index) li: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let t = i32(li);
  let unit = i32(w.x);
  let m = i32(w.y + u.rect.y);
  let isQ = unit < ${t.heads};
  let isK = !isQ && unit < ${t.heads+t.kvHeads};
  let head = select(select(unit - ${t.heads+t.kvHeads}, unit - ${t.heads}, isK), unit, isQ);
  let base = select(select(${r+o}, ${r}, isK), 0, isQ) + head * ${e};
  let v = pf(base + t, m);
  sq[t] = v;
  workgroupBarrier();
  // (Summed as the GLSL pass sums: texels in order, each a fused multiply-add, as its \`s += v * v\` compiles; then the 4 lanes.)
  var s4 = vec4<f32>(0.0);
  for (var i = 0; i < ${e}; i++) { s4 = fma(sq[i], sq[i], s4); }
  let inv = inverseSqrt(dot(s4, vec4<f32>(1.0)) / ${t.headDim}.0 + u.eps);
  let n = v * inv * select(textureLoad(tKN, vec2<i32>(t, 0), 0), textureLoad(tQN, vec2<i32>(t, 0), 0), isQ);
  nv[t] = n;
  workgroupBarrier();
  var r = n;
  if (t < 2 * u.pairTexels) {
    let first = t < u.pairTexels;
    let tp = select(t - u.pairTexels, t + u.pairTexels, first);
    let f = select(tp, t, first);
    let p = nv[tp];
    let pos = u.pos0 + m;
    let pl = pos & ${t.ropeLow-1};
    let ph = ${t.ropeLow} + (pos >> ${Math.log2(t.ropeLow)}u);
    let c1 = textureLoad(tRope, vec2<i32>(f, pl), 0);
    let s1 = textureLoad(tRope, vec2<i32>(${e/2} + f, pl), 0);
    let c2 = textureLoad(tRope, vec2<i32>(f, ph), 0);
    let s2 = textureLoad(tRope, vec2<i32>(${e/2} + f, ph), 0);
    let cs = c1 * c2 - s1 * s2;
    let sn = s1 * c2 + c1 * s2;
    r = select(n * cs + p * sn, n * cs - p * sn, first);
  }
  workgroupBarrier();
  nv[t] = r;
  workgroupBarrier();
  if (isQ) {
    textureStore(outQ, vec2<i32>(head * ${e} + t, m), r * u.scale);
  } else if (t < ${e/2}) {
    // Token m's slot of the cache.
    var slot = u.slot0 + m;
    if (u.ring > 0) { slot = slot % u.ring; }
    let kx = (slot >> u32(u.kvShift)) * u.kvWidth + head * ${e/2} + t;
    let ky = slot & ((1 << u32(u.kvShift)) - 1);
    if (isK) {
      textureStore(outKV, vec2<i32>(kx, ky), h2(nv[2 * t], nv[2 * t + 1]));
    } else {
      textureStore(outKV, vec2<i32>(kx + ${o/2}, ky), h2(pf(base + 2 * t, m), pf(base + 2 * t + 1, m)));
    }
  }
}
`,inputs:i,uniforms:[{name:"uPos0",type:"int"},{name:"uPairTexels",type:"int"},{name:"uSliceStride",type:"int"},{name:"uRing",type:"int"},{name:"uKvShift",type:"int"},{name:"uKvWidth",type:"int"},{name:"uSlot0",type:"int"},{name:"uEps",type:"float"},{name:"uScale",type:"float"}],groups:u=>[t.heads+2*t.kvHeads,u.height]}}function Lu(){return{code:`
struct Uni { rect: vec4<u32>, outW: i32, logitRows: i32, headSplit: i32, headStride: i32, penaltyRow0: i32, allowedEnabled: i32, allowedWidth: i32, allowedRows: i32, allowedStride: i32, penalty: f32, presence: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tLogits: texture_2d<f32>;
@group(0) @binding(2) var tMask: texture_2d<u32>;
@group(0) @binding(3) var tAllowed: texture_2d<u32>;
@group(0) @binding(4) var out0: texture_storage_2d<rgba32float, write>;
var<workgroup> bv: array<f32, 64>;
var<workgroup> bi: array<i32, 64>;
fn penalized(v0: f32, m: u32, id: i32, r: i32) -> f32 {
  var v = v0;
  if (u.allowedEnabled != 0) {
    let word = id >> 5u;
    let maskRow = select(r, 0, u.allowedRows == 1);
    if (maskRow >= u.allowedRows) { return -1e30; }
    let bits = textureLoad(tAllowed, vec2<i32>(word % u.allowedWidth, word / u.allowedWidth + maskRow * u.allowedStride), 0).x;
    if ((bits & (1u << u32(id & 31))) == 0u) { return -1e30; }
  }
  if (m == 2u) { return -1e30; }
  let seen = m == 1u || m == 3u;
  if (seen) { v = select(v / u.penalty, v * u.penalty, v < 0.0); }
  return select(v, v - u.presence, seen);
}
@compute @workgroup_size(64)
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let c = i32(w.x);
  let r = i32(w.y);
  let t = i32(l);
  let texel = c * 64 + t;
  let p = vec2<i32>(texel % u.outW, texel / u.outW);
  var v = vec4<f32>(0.0);
  for (var s = 0; s < 4; s++) {
    if (s >= u.headSplit) { break; }
    v += textureLoad(tLogits, vec2<i32>(p.x, p.y + r * u.logitRows + s * u.headStride), 0);
  }
  let base = 4 * p.x;
  let id = 4 * texel;
  let pr = r + u.penaltyRow0;
  let q = vec4<f32>(
    penalized(v.x, textureLoad(tMask, vec2<i32>(base, p.y), 0).x, id, pr),
    penalized(v.y, textureLoad(tMask, vec2<i32>(base + 1, p.y), 0).x, id + 1, pr),
    penalized(v.z, textureLoad(tMask, vec2<i32>(base + 2, p.y), 0).x, id + 2, pr),
    penalized(v.w, textureLoad(tMask, vec2<i32>(base + 3, p.y), 0).x, id + 3, pr));
  // (As the GLSL scan: strictly larger replaces, so the first of equals stays.)
  var mx = -3e38;
  var at = 0;
  if (q.x > mx) { mx = q.x; at = 4 * t; }
  if (q.y > mx) { mx = q.y; at = 4 * t + 1; }
  if (q.z > mx) { mx = q.z; at = 4 * t + 2; }
  if (q.w > mx) { mx = q.w; at = 4 * t + 3; }
  bv[l] = mx;
  bi[l] = at;
  workgroupBarrier();
  for (var s = 32u; s > 0u; s >>= 1u) {
    if (l < s) {
      let ov = bv[l + s];
      let oi = bi[l + s];
      if (ov > bv[l] || (ov == bv[l] && oi < bi[l])) { bv[l] = ov; bi[l] = oi; }
    }
    workgroupBarrier();
  }
  if (l == 0u) { textureStore(out0, vec2<i32>(c, r), vec4<f32>(bv[0], f32(bi[0]), 0.0, 0.0)); }
}
`,inputs:[{name:"uLogits",kind:"f"},{name:"uMask",kind:"u"},{name:"uAllowed",kind:"u"}],uniforms:[{name:"uOutW",type:"int"},{name:"uLogitRows",type:"int"},{name:"uHeadSplit",type:"int"},{name:"uHeadStride",type:"int"},{name:"uPenaltyRow0",type:"int"},{name:"uAllowedEnabled",type:"int"},{name:"uAllowedWidth",type:"int"},{name:"uAllowedRows",type:"int"},{name:"uAllowedStride",type:"int"},{name:"uPenalty",type:"float"},{name:"uPresencePenalty",type:"float"}],groups:n=>[n.width,n.height]}}function Qr(t){return{code:`
struct Uni { rect: vec4<u32>, row: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tMax: texture_2d<f32>;
@group(0) @binding(2) var out0: texture_storage_2d<${t.rows?"rgba32float":"r32uint"}, write>;
var<workgroup> bv: array<f32, 256>;
var<workgroup> bi: array<i32, 256>;
@compute @workgroup_size(256)
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let row = ${t.rows?"i32(u.rect.y + w.y)":"u.row"};
  var mx = -3e38;
  var at = 0;
  for (var i = i32(l); i < ${t.chunks}; i += 256) {
    let v = textureLoad(tMax, vec2<i32>(i, row), 0).x;
    if (v > mx) { mx = v; at = i; }
  }
  bv[l] = mx;
  bi[l] = at;
  workgroupBarrier();
  for (var s = 128u; s > 0u; s >>= 1u) {
    if (l < s) {
      let ov = bv[l + s];
      let oi = bi[l + s];
      if (ov > bv[l] || (ov == bv[l] && oi < bi[l])) { bv[l] = ov; bi[l] = oi; }
    }
    workgroupBarrier();
  }
  if (l == 0u) {
    let best = bi[0];
    let pos = i32(textureLoad(tMax, vec2<i32>(best, row), 0).y);
    ${t.rows?"textureStore(out0, vec2<i32>(0, row), vec4<f32>(f32(best * 256 + pos), bv[0], 0.0, 0.0));":"textureStore(out0, vec2<i32>(0, 0), vec4<u32>(u32(best * 256 + pos), 0u, 0u, 0u));"}
  }
}
`,inputs:[{name:"uMax",kind:"f"}],uniforms:[{name:"uRow",type:"int"}],groups:n=>[1,t.rows?n.height:1]}}var hs=128;function Vr(t){let e=t.headDim/8,n=t.heads/t.kvHeads,i=t.keys??hs,s=2*i,r=s/(n*e),o=16*n*2*e+4*n*s+8*n*i+16*s;return Number.isInteger(e)&&e%2===0&&Number.isInteger(n)&&Number.isInteger(r)&&Number.isInteger(i/r)&&o<=16384}function zu(t){let e=t.headDim/8,n=t.heads/t.kvHeads,i=t.keys??hs,s=2*i,r=n*e,o=s/r,a=i/o;if(!Vr(t))throw new Error(`No native attention for ${n} heads of ${t.headDim} at ${i} keys.`);let u=2*e+1,c=Array.from({length:n},(l,f)=>f);return{code:`
struct Uni { rect: vec4<u32>, qSlot0: i32, ring: i32, j0: i32, keys: i32, qpos: i32, window: i32, kvShift: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tKV: texture_2d<u32>;
@group(0) @binding(2) var out0: texture_storage_2d<rgba32float, write>;
var<workgroup> q: array<vec4<f32>, ${n*2*e}>;
var<workgroup> part: array<f32, ${n*s}>;
var<workgroup> s: array<f32, ${n*i}>;
var<workgroup> red: array<f32, ${n*i}>;
var<workgroup> acc: array<vec4<f32>, ${s}>;
fn kvAt(x: i32, slot: i32) -> vec2<i32> {
  return vec2<i32>(x + (slot >> u32(u.kvShift)) * ${t.kvWidth}, slot & ((1 << u32(u.kvShift)) - 1));
}
fn ringed(j: i32) -> i32 { return select(j, j - (j / u.ring) * u.ring, u.ring > 0); }
fn lo(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.x), unpack2x16float(w.y)); }
fn hi(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.z), unpack2x16float(w.w)); }
@compute @workgroup_size(${s})
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let kh = i32(w.x);
  let c = i32(w.y);
  let t = i32(l);
  // The group's queries (pre-scaled f32 bits in the cache's slots).
  if (t < ${n*2*e}) {
    let g = t / ${2*e};
    let qt = (kh * ${n} + g) * ${2*e};
    let slot = ringed(u.qSlot0 + qt / ${t.kvWidth});
    let p = kvAt(qt - (qt / ${t.kvWidth}) * ${t.kvWidth}, slot);
    q[t] = bitcast<vec4<f32>>(textureLoad(tKV, vec2<i32>(p.x + (t - g * ${2*e}), p.y), 0));
  }
  workgroupBarrier();
  // Half a key's scores: key t / 2, texels from (t % 2) \xB7 U / 2.
  let kk = t / 2;
  let h0 = (t % 2) * ${e/2};
  let jk = u.j0 + c * ${i} + kk;
  let liveK = jk - u.j0 < u.keys && jk <= u.qpos && (u.window <= 0 || u.qpos - jk < u.window);
  let pk = kvAt(kh * ${e}, select(0, ringed(jk), liveK));
${c.map(l=>`  var a${l} = vec4<f32>(0.0);`).join(`
`)}
  for (var x = h0; x < h0 + ${e/2}; x++) {
    let k = textureLoad(tKV, vec2<i32>(pk.x + x, pk.y), 0);
    let kl = lo(k);
    let kv = hi(k);
${c.map(l=>`    a${l} += q[${l*2*e} + 2 * x] * kl + q[${l*2*e} + 2 * x + 1] * kv;`).join(`
`)}
  }
${c.map(l=>`  part[${l*s} + t] = dot(a${l}, vec4<f32>(1.0));`).join(`
`)}
  workgroupBarrier();
  // Key t's scores (masked: -1e30), every member's max at once.
  let live = t < ${i} && (u.j0 + c * ${i} + t) - u.j0 < u.keys && (u.j0 + c * ${i} + t) <= u.qpos && (u.window <= 0 || u.qpos - (u.j0 + c * ${i} + t) < u.window);
  if (t < ${i}) {
${c.map(l=>`    let sc${l} = select(-1e30, part[${l*s} + 2 * t] + part[${l*s} + 2 * t + 1], live);
    s[${l*i} + t] = sc${l};
    red[${l*i} + t] = sc${l};`).join(`
`)}
  }
  workgroupBarrier();
  for (var st = ${i/2}; st > 0; st >>= 1u) {
    if (t < st) {
${c.map(l=>`      red[${l*i} + t] = max(red[${l*i} + t], red[${l*i} + t + st]);`).join(`
`)}
    }
    workgroupBarrier();
  }
${c.map(l=>`  let m${l} = red[${l*i}];`).join(`
`)}
  workgroupBarrier();
  if (t < ${i}) {
${c.map(l=>`    let e${l} = select(0.0, exp(s[${l*i} + t] - m${l}), live && m${l} > -1e29);
    s[${l*i} + t] = e${l};
    red[${l*i} + t] = e${l};`).join(`
`)}
  }
  workgroupBarrier();
  for (var st = ${i/2}; st > 0; st >>= 1u) {
    if (t < st) {
${c.map(l=>`      red[${l*i} + t] = red[${l*i} + t] + red[${l*i} + t + st];`).join(`
`)}
    }
    workgroupBarrier();
  }
${c.map(l=>`  let l${l} = red[${l*i}];`).join(`
`)}
  // Weighted values: pair (member g, texel x) = t % ${r}, keys of group t / ${r}.
  let pair = t % ${r};
  let g = pair / ${e};
  let x = pair % ${e};
  let grp = t / ${r};
  var vlo = vec4<f32>(0.0);
  var vhi = vec4<f32>(0.0);
  for (var i = grp * ${a}; i < grp * ${a} + ${a}; i++) {
    let e = s[g * ${i} + i];
    if (e != 0.0) {
      let v = textureLoad(tKV, kvAt(${t.kvHeads*e} + kh * ${e} + x, ringed(u.j0 + c * ${i} + i)), 0);
      vlo += e * lo(v);
      vhi += e * hi(v);
    }
  }
  // The groups' sums, lo then hi through one buffer (16 KiB of workgroup memory is WebGPU's default limit).
  acc[t] = vlo;
  workgroupBarrier();
  var sl = vec4<f32>(0.0);
  if (t < ${r}) { for (var r = 0; r < ${o}; r++) { sl += acc[r * ${r} + t]; } }
  workgroupBarrier();
  acc[t] = vhi;
  workgroupBarrier();
  if (t < ${r}) {
    var sh = vec4<f32>(0.0);
    for (var r = 0; r < ${o}; r++) { sh += acc[r * ${r} + t]; }
    let h = kh * ${n} + g;
    textureStore(out0, vec2<i32>(h * ${u} + 2 * x, c), sl);
    textureStore(out0, vec2<i32>(h * ${u} + 2 * x + 1, c), sh);
  }
  if (t < ${n}) {
    let h = kh * ${n} + t;
${c.map(l=>`    if (t == ${l}) { textureStore(out0, vec2<i32>(h * ${u} + ${2*e}, c), select(vec4<f32>(m${l}, l${l}, 0.0, 0.0), vec4<f32>(-1e30, 0.0, 0.0, 0.0), m${l} <= -1e29)); }`).join(`
`)}
  }
}
`,inputs:[{name:"uKV",kind:"u"}],uniforms:["uQSlot0","uRing","uJ0","uKeys","uQPos","uWindow","uKvShift"].map(l=>({name:l,type:"int"})),groups:l=>[l.width,l.height]}}function Ku(t){let e=t.headDim/8,n=2*e+1;return{code:`
struct Uni { rect: vec4<u32>, chunks: i32, gateTexel: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tP: texture_2d<f32>;
@group(0) @binding(2) var tQKVG: texture_2d<f32>;
@group(0) @binding(3) var out0: texture_storage_2d<rgba32uint, write>;
fn pf(x: i32) -> vec4<f32> {
  var a = vec4<f32>(0.0);
  for (var k = 0; k < ${t.split}; k++) { a += textureLoad(tQKVG, vec2<i32>(x, k), 0); }
  return a;
}
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let c = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let d = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(c.xy), pack2x16float(c.zw), pack2x16float(d.xy), pack2x16float(d.zw));
}
@compute @workgroup_size(${e})
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let h = i32(w.x);
  let x = i32(l);
  var mx = -1e30;
  var sum = 0.0;
  var vlo = vec4<f32>(0.0);
  var vhi = vec4<f32>(0.0);
  for (var c = 0; c < u.chunks; c++) {
    let ml = textureLoad(tP, vec2<i32>(h * ${n} + ${2*e}, c), 0).xy;
    let mn = max(mx, ml.x);
    let scale = exp(mx - mn);
    let wgt = exp(ml.x - mn);
    sum = sum * scale + ml.y * wgt;
    vlo = vlo * scale + wgt * textureLoad(tP, vec2<i32>(h * ${n} + 2 * x, c), 0);
    vhi = vhi * scale + wgt * textureLoad(tP, vec2<i32>(h * ${n} + 2 * x + 1, c), 0);
    mx = mn;
  }
  let ox = h * ${e} + x;
${t.gate==="dim"?`  let g0 = pf(u.gateTexel + 2 * ox);
  let g1 = pf(u.gateTexel + 2 * ox + 1);
  textureStore(out0, vec2<i32>(ox, 0), h2(vlo / (sum * (1.0 + exp(-g0))), vhi / (sum * (1.0 + exp(-g1)))));`:t.gate?`  let gate = pf(u.gateTexel + h / 4)[h & 3];
  let scale = 1.0 / (sum * (1.0 + exp(-gate)));
  textureStore(out0, vec2<i32>(ox, 0), h2(vlo * scale, vhi * scale));`:`  let scale = 1.0 / sum;
  textureStore(out0, vec2<i32>(ox, 0), h2(vlo * scale, vhi * scale));`}
}
`,inputs:[{name:"uP",kind:"f"},{name:"uQKVG",kind:"f"}],uniforms:[{name:"uChunks",type:"int"},{name:"uGateTexel",type:"int"}],groups:s=>[s.width,1]}}function Xr(t){let e=t.normed==="weights",n=!!t.normed;if(t.f32&&t.normed)throw new Error("The buffer matvec reads f32 inputs as they are, or normed ones.");let i=e?Array.from({length:8},(o,a)=>`    let A${a} = textureLoad(tA, vec2<i32>(kb * 8 + ${a}, m), 0) * textureLoad(tNorm, vec2<i32>(kb * 8 + ${a}, 0), 0);`).join(`
`):t.f32?Array.from({length:8},(o,a)=>`    let A${a} = textureLoad(tA, vec2<i32>(u.aOff + kb * 8 + ${a}, m), 0);`).join(`
`):[0,1,2,3].map(o=>`    let a${o} = textureLoad(tA, vec2<i32>(u.aOff + kb * 4 + ${o}, m), 0);
    let A${2*o} = lo(a${o});
    let A${2*o+1} = hi(a${o});`).join(`
`),s=t.bits===8?[0,1,2,3].map(o=>`    {
      let q0 = bW[base + kb * 8 + ${2*o}];
      let q1 = bW[base + kb * 8 + ${2*o+1}];
      b.${"xyzw"[o]} = dot(s8(q0.x), A0) + dot(s8(q0.y), A1) + dot(s8(q0.z), A2) + dot(s8(q0.w), A3) + dot(s8(q1.x), A4) + dot(s8(q1.y), A5) + dot(s8(q1.z), A6) + dot(s8(q1.w), A7);
    }`).join(`
`):[0,1,2,3].map(o=>`    {
      let q = bW[base + kb * 4 + ${o}];
      b.${"xyzw"[o]} = 255.0 * (dot(unpack4x8unorm(q.x & NB), A0) + dot(unpack4x8unorm(q.y & NB), A1) + dot(unpack4x8unorm(q.z & NB), A2) + dot(unpack4x8unorm(q.w & NB), A3)
        + dot(unpack4x8unorm((q.x >> 4u) & NB), A4) + dot(unpack4x8unorm((q.y >> 4u) & NB), A5) + dot(unpack4x8unorm((q.z >> 4u) & NB), A6) + dot(unpack4x8unorm((q.w >> 4u) & NB), A7));
    }`).join(`
`);return{code:`
struct Uni { rect: vec4<u32>, kb: i32, h: i32, rowTexels: i32, width: i32, aOff: i32, rOff: i32, texels: i32, parts: i32, eps: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tA: texture_2d<${e||t.f32?"f32":"u32"}>;
@group(0) @binding(2) var tS: texture_2d<${t.zeros?"u32":"f32"}>;
${e?"@group(0) @binding(3) var tNorm: texture_2d<f32>;":""}
${n?`@group(0) @binding(${e?4:3}) var tR: texture_2d<f32>;`:""}
@group(0) @binding(${2+(e?1:0)+(n?1:0)+1}) var<storage, read> bW: array<vec4<u32>>;
@group(0) @binding(${2+(e?1:0)+(n?1:0)+2}) var out0: texture_storage_2d<${t.format}, write>;
var<workgroup> red: array<vec4<f32>, ${t.wg}>;
const NB = 0x0F0F0F0Fu;
fn lo(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.x), unpack2x16float(w.y)); }
fn hi(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.z), unpack2x16float(w.w)); }
fn s8(w: u32) -> vec4<f32> { return vec4<f32>(bitcast<vec4<i32>>(vec4<u32>(w) << vec4<u32>(24u, 16u, 8u, 0u)) >> vec4<u32>(24u)); }
@compute @workgroup_size(${t.wg})
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let g = i32(w.x);
  let m = i32(w.y);
  let col = g / u.h;
  let gr = g - col * u.h;
  let base = (gr * u.width + col * u.rowTexels) / 4;
  let sx = col * u.kb;
  var acc = vec4<f32>(0.0);
  for (var kb = i32(l); kb < u.kb; kb += ${t.wg}) {
${t.zeros?`    // (Packed: the block's 4 scales, then its 4 zero points, as halves; see GpuMatrix.packed.)
    let sz = textureLoad(tS, vec2<i32>(sx + kb, gr), 0);
    let d = vec4<f32>(unpack2x16float(sz.x), unpack2x16float(sz.y));
    let z = vec4<f32>(unpack2x16float(sz.z), unpack2x16float(sz.w));`:"    let d = textureLoad(tS, vec2<i32>(sx + kb, gr), 0);"}
${i}
    let sa = dot(A0 + A1 + A2 + A3 + A4 + A5 + A6 + A7, vec4<f32>(1.0));
    var b = vec4<f32>(0.0);
${s}
    acc += ${t.bits===8?"d * b":t.zeros?"d * (b - z * sa)":"d * (b - 8.0 * sa)"};
  }
  red[l] = acc;
  workgroupBarrier();
${Array.from({length:Math.log2(t.wg)},(o,a)=>t.wg>>a+1).map(o=>`  if (l < ${o}u) { red[l] += red[l + ${o}u]; }
  workgroupBarrier();`).join(`
`)}
  if (l == 0u) {
    var r = red[0];
${n?`    var s = vec4<f32>(0.0);
    for (var p = 0; p < u.parts; p++) { s += textureLoad(tR, vec2<i32>(u.rOff + p, m), 0); }
    r *= inverseSqrt(dot(s, vec4<f32>(1.0)) / f32(u.texels * 4) + u.eps)${t.normed==="prescaled"?" * 32.0":""};`:""}
    textureStore(out0, vec2<i32>(g + i32(u.rect.x), m), r);
  }
}`,inputs:[{name:"uA",kind:e||t.f32?"f":"u"},{name:"uS",kind:t.zeros?"u":"f"},...e?[{name:"uNorm",kind:"f"}]:[],...n?[{name:"uR",kind:"f"}]:[]],buffers:[{name:"uW"}],uniforms:[{name:"uKb",type:"int"},{name:"uH",type:"int"},{name:"uRowTexels",type:"int"},{name:"uWidth",type:"int"},{name:"uAOff",type:"int"},{name:"uROff",type:"int"},{name:"uTexels",type:"int"},{name:"uParts",type:"int"},{name:"uEps",type:"float"}],groups:o=>[o.width,o.height]}}function Gu(t){let e=t.normed==="weights",n=!!t.normed,i=2*t.lanes,s=64/i,r=e?Array.from({length:8},(a,u)=>`      let A${u} = textureLoad(tA, vec2<i32>(kb * 8 + ${u}, m), 0) * textureLoad(tNorm, vec2<i32>(kb * 8 + ${u}, 0), 0);`).join(`
`):[0,1,2,3].map(a=>`      let a${a} = textureLoad(tA, vec2<i32>(u.aOff + kb * 4 + ${a}, m), 0);
      let A${2*a} = lo(a${a});
      let A${2*a+1} = hi(a${a});`).join(`
`);return{code:`
struct Uni { rect: vec4<u32>, kb: i32, h: i32, rowTexels: i32, width: i32, groups: i32, aOff: i32, rOff: i32, texels: i32, parts: i32, eps: f32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tA: texture_2d<${e?"f32":"u32"}>;
@group(0) @binding(2) var tS: texture_2d<${t.zeros?"u32":"f32"}>;
${e?"@group(0) @binding(3) var tNorm: texture_2d<f32>;":""}
${n?`@group(0) @binding(${e?4:3}) var tR: texture_2d<f32>;`:""}
@group(0) @binding(${2+(e?1:0)+(n?1:0)+1}) var<storage, read> bW: array<vec4<u32>>;
@group(0) @binding(${2+(e?1:0)+(n?1:0)+2}) var out0: texture_storage_2d<${t.format}, write>;
var<workgroup> pairs: array<vec2<f32>, 64>;
fn lo(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.x), unpack2x16float(w.y)); }
fn hi(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.z), unpack2x16float(w.w)); }
fn rd(q: vec4<u32>, A0: vec4<f32>, A1: vec4<f32>, A2: vec4<f32>, A3: vec4<f32>, A4: vec4<f32>, A5: vec4<f32>, A6: vec4<f32>, A7: vec4<f32>) -> f32 {
  let n = 0x0F0F0F0Fu;
  return 255.0 * (dot(unpack4x8unorm(q.x & n), A0) + dot(unpack4x8unorm(q.y & n), A1) + dot(unpack4x8unorm(q.z & n), A2) + dot(unpack4x8unorm(q.w & n), A3)
    + dot(unpack4x8unorm((q.x >> 4u) & n), A4) + dot(unpack4x8unorm((q.y >> 4u) & n), A5) + dot(unpack4x8unorm((q.z >> 4u) & n), A6) + dot(unpack4x8unorm((q.w >> 4u) & n), A7));
}
fn s8(w: u32) -> vec4<f32> { return vec4<f32>(bitcast<vec4<i32>>(vec4<u32>(w) << vec4<u32>(24u, 16u, 8u, 0u)) >> vec4<u32>(24u)); }
fn rd8(q0: vec4<u32>, q1: vec4<u32>, A0: vec4<f32>, A1: vec4<f32>, A2: vec4<f32>, A3: vec4<f32>, A4: vec4<f32>, A5: vec4<f32>, A6: vec4<f32>, A7: vec4<f32>) -> f32 {
  return dot(s8(q0.x), A0) + dot(s8(q0.y), A1) + dot(s8(q0.z), A2) + dot(s8(q0.w), A3) + dot(s8(q1.x), A4) + dot(s8(q1.y), A5) + dot(s8(q1.z), A6) + dot(s8(q1.w), A7);
}
@compute @workgroup_size(64)
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let t = i32(l % ${i}u);
  let lane = t / 2;
  let p = t % 2;
  let g = i32(w.x) * ${s} + i32(l / ${i}u);
  let m = i32(w.y);
  let live = g < u.groups;
  let col = g / u.h;
  let gr = g - col * u.h;
  let base = (gr * u.width + col * u.rowTexels) / 4${t.bits===8?"":" + p"};
  let sx = col * u.kb;
  var acc = vec2<f32>(0.0);
  if (live) {
    for (var kb = lane; kb < u.kb; kb += ${t.lanes}) {
${r}
      let sa = dot(A0 + A1 + A2 + A3 + A4 + A5 + A6 + A7, vec4<f32>(1.0));
${t.zeros?`      let sz = textureLoad(tS, vec2<i32>(sx + kb, gr), 0);
      let d4 = vec4<f32>(unpack2x16float(sz.x), unpack2x16float(sz.y));
      let z4 = vec4<f32>(unpack2x16float(sz.z), unpack2x16float(sz.w));
      let z = select(z4.xz, z4.yw, p == 1);`:"      let d4 = textureLoad(tS, vec2<i32>(sx + kb, gr), 0);"}
      let d = select(d4.xz, d4.yw, p == 1);
${t.bits===8?`      let r0 = base + kb * 8 + 2 * p;
      let r2 = r0 + 4;
      acc += d * vec2<f32>(rd8(bW[r0], bW[r0 + 1], A0, A1, A2, A3, A4, A5, A6, A7), rd8(bW[r2], bW[r2 + 1], A0, A1, A2, A3, A4, A5, A6, A7));`:`      acc += d * (vec2<f32>(rd(bW[base + kb * 4], A0, A1, A2, A3, A4, A5, A6, A7), rd(bW[base + kb * 4 + 2], A0, A1, A2, A3, A4, A5, A6, A7)) - ${t.zeros?"z":"8.0"} * sa);`}
    }
  }
${n?`  var s = vec4<f32>(0.0);
  for (var q = 0; q < u.parts; q++) { s += textureLoad(tR, vec2<i32>(u.rOff + q, m), 0); }
  acc *= inverseSqrt(dot(s, vec4<f32>(1.0)) / f32(u.texels * 4) + u.eps)${t.normed==="prescaled"?" * 32.0":""};`:""}
  pairs[l] = acc;
  workgroupBarrier();
  if (live && p == 0) {
    let b = pairs[l + 1u];
    textureStore(out0, vec2<i32>(g + i32(u.rect.x), m * ${t.lanes} + lane), vec4<f32>(acc.x, b.x, acc.y, b.y));
  }
}`,inputs:[{name:"uA",kind:e?"f":"u"},{name:"uS",kind:t.zeros?"u":"f"},...e?[{name:"uNorm",kind:"f"}]:[],...n?[{name:"uR",kind:"f"}]:[]],buffers:[{name:"uW"}],uniforms:[{name:"uKb",type:"int"},{name:"uH",type:"int"},{name:"uRowTexels",type:"int"},{name:"uWidth",type:"int"},{name:"uG",type:"int"},{name:"uAOff",type:"int"},{name:"uROff",type:"int"},{name:"uTexels",type:"int"},{name:"uParts",type:"int"},{name:"uEps",type:"float"}],groups:a=>[Math.ceil(a.width/s),a.height]}}function ju(t){if(t.toBuffer&&!t.h2)throw new Error("A dequant into a buffer writes h2 texels.");let e=t.bits??4,n=t.h2?4:8,i=[0,1,2,3,4,5,6,7],s=e===8?i:[0,1,2,3],r=(u,c)=>t.toBuffer?`  out0[at + ${u}] = ${c};`:`  textureStore(out0, vec2<i32>(x + ${u}, y), ${c});`,o=u=>(t.h2?[0,1,2,3].map(c=>r(c,`h2(${u(2*c)}, ${u(2*c+1)})`)):i.map(c=>r(c,u(c)))).join(`
`);return{code:`
struct Uni { rect: vec4<u32>, kb: i32, h: i32, rowTexels: i32, width: i32, kq: i32, kq0: i32, hd: i32, n: i32, row0: i32, stride: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tS: texture_2d<${t.zeros?"u32":"f32"}>;
@group(0) @binding(2) var<storage, read> bW: array<u32>;
${t.toBuffer?"@group(0) @binding(3) var<storage, read_write> out0: array<vec4<u32>>;":`@group(0) @binding(3) var out0: texture_storage_2d<${t.h2?"rgba32uint":"rgba16float"}, write>;`}
${e===8?"fn q(w: u32) -> vec4<f32> { return vec4<f32>(bitcast<vec4<i32>>(vec4<u32>(w) << vec4<u32>(24u, 16u, 8u, 0u)) >> vec4<u32>(24u)); }":"fn q(w: u32, s: vec4<u32>, z: f32) -> vec4<f32> { return vec4<f32>((vec4<u32>(w) >> s) & vec4<u32>(15u)) - z; }"}
${t.h2?`fn h2(a0: vec4<f32>, b0: vec4<f32>) -> vec4<u32> {
  let a = clamp(a0, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let b = clamp(b0, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(a.xy), pack2x16float(a.zw), pack2x16float(b.xy), pack2x16float(b.zw));
}`:""}
@compute @workgroup_size(64, 1)
fn main(@builtin(global_invocation_id) id: vec3<u32>) {
  // Blocks a column, and this thread's: block kbl of column c.
  let kbs = u.kq >> 3u;
  let c = i32(id.x) / kbs;
  let kbl = i32(id.x) - c * kbs;
  let x = ${t.h2?"c * (u.kq >> 1u) + 4 * kbl":"c * u.kq + 8 * kbl"};
  if (id.y >= u.rect.w || x >= i32(u.rect.z)) { return; }
  let y = i32(id.y + u.rect.y);
  ${t.toBuffer?"let at = y * u.stride + x;":""}
  var row = c * u.hd + y;
  if (row >= u.n) {
${o(()=>"vec4<f32>(0.0)")}
    return;
  }
  row += u.row0;
  let g = row / 4;
  let r = row - g * 4;
  let col = g / u.h;
  let gr = g - col * u.h;
  let kb = (u.kq0 >> 3u) + kbl;
${t.zeros?`  // (Packed: the block's 4 scales, then its 4 zero points, as halves; see GpuMatrix.packed.)
  let sz = textureLoad(tS, vec2<i32>(col * u.kb + kb, gr), 0);
  let d = vec4<f32>(unpack2x16float(sz.x), unpack2x16float(sz.y))[r];
  let z = vec4<f32>(unpack2x16float(sz.z), unpack2x16float(sz.w))[r];`:`  let d = textureLoad(tS, vec2<i32>(col * u.kb + kb, gr), 0)[r];${e===8?"":`
  let z = 8.0;`}`}
  let wb = gr * u.width + col * u.rowTexels + kb * ${4*s.length} + r * ${s.length};
${s.map(u=>`  let w${u} = bW[wb + ${u}];`).join(`
`)}
${i.map(u=>`  let v${u} = ${e===8?`q(w${u})`:`q(w${u&3}, vec4<u32>(${u<4?"0u, 8u, 16u, 24u":"4u, 12u, 20u, 28u"}), z)`} * d;`).join(`
`)}
${o(u=>`v${u}`)}
}`,inputs:[{name:"uS",kind:t.zeros?"u":"f"}],buffers:[{name:"uW"}],uniforms:[{name:"uKb",type:"int"},{name:"uH",type:"int"},{name:"uRowTexels",type:"int"},{name:"uWidth",type:"int"},{name:"uKq",type:"int"},{name:"uKq0",type:"int"},{name:"uHd",type:"int"},{name:"uN",type:"int"},{name:"uRow0",type:"int"},{name:"uStride",type:"int"}],groups:u=>[Math.ceil(u.width/n/64),u.height]}}function Uu(){return{code:`
struct Uni { rect: vec4<u32>, kq: i32, kqW: i32, kq0: i32, hd: i32, sliceRows: i32, kqSlice: i32, row0: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tW: texture_2d<f32>;
@group(0) @binding(2) var tA: texture_2d<f32>;
@group(0) @binding(3) var out0: texture_storage_2d<rgba32uint, write>;
@group(0) @binding(4) var out1: texture_storage_2d<rgba32uint, write>;
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let c = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let d = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(c.xy), pack2x16float(c.zw), pack2x16float(d.xy), pack2x16float(d.zw));
}
@compute @workgroup_size(8, 16)
fn main(@builtin(local_invocation_id) l: vec3<u32>, @builtin(workgroup_id) w: vec3<u32>) {
  // Row y of the rectangle (absolute: the pacing may cut it into bands), row groups g and g + 1.
  let yr = w.x * 16u + l.y;
  let gp = 2u * (w.y * 8u + l.x);
  if (yr >= u.rect.w || gp >= u.rect.z) { return; }
  let y = i32(yr + u.rect.y);
  let g = i32(gp + u.rect.x);
  let two = gp + 1u < u.rect.z;
  let slice = y / u.sliceRows;
  let m0 = 4 * (y - slice * u.sliceRows);
  let row = 4 * g - u.row0;
  let c = row / u.hd;
  let wx = c * u.kqW - u.kq0;
  let wy = row - c * u.hd;
  let c2 = (row + 4) / u.hd;
  let wx2 = c2 * u.kqW - u.kq0;
  let wy2 = row + 4 - c2 * u.hd;
  let kq0 = slice * u.kqSlice;
  let kq1 = min(u.kq, kq0 + u.kqSlice);
  var a0 = vec4<f32>(0.0); var a1 = vec4<f32>(0.0); var a2 = vec4<f32>(0.0); var a3 = vec4<f32>(0.0);
  var b0 = vec4<f32>(0.0); var b1 = vec4<f32>(0.0); var b2 = vec4<f32>(0.0); var b3 = vec4<f32>(0.0);
  for (var kq = kq0; kq < kq1; kq++) {
    let w0 = textureLoad(tW, vec2<i32>(wx + kq, wy), 0);
    let w1 = textureLoad(tW, vec2<i32>(wx + kq, wy + 1), 0);
    let w2 = textureLoad(tW, vec2<i32>(wx + kq, wy + 2), 0);
    let w3 = textureLoad(tW, vec2<i32>(wx + kq, wy + 3), 0);
    let w4 = textureLoad(tW, vec2<i32>(wx2 + kq, wy2), 0);
    let w5 = textureLoad(tW, vec2<i32>(wx2 + kq, wy2 + 1), 0);
    let w6 = textureLoad(tW, vec2<i32>(wx2 + kq, wy2 + 2), 0);
    let w7 = textureLoad(tW, vec2<i32>(wx2 + kq, wy2 + 3), 0);
${[0,1,2,3].map(e=>`    { let a = textureLoad(tA, vec2<i32>(kq, m0 + ${e}), 0);
      a${e} += vec4<f32>(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a));
      b${e} += vec4<f32>(dot(w4, a), dot(w5, a), dot(w6, a), dot(w7, a)); }`).join(`
`)}
  }
  textureStore(out0, vec2<i32>(g, y), h2(a0, a1));
  textureStore(out1, vec2<i32>(g, y), h2(a2, a3));
  if (two) {
    textureStore(out0, vec2<i32>(g + 1, y), h2(b0, b1));
    textureStore(out1, vec2<i32>(g + 1, y), h2(b2, b3));
  }
}`,inputs:[{name:"uW",kind:"f"},{name:"uA",kind:"f"}],uniforms:[{name:"uKq",type:"int"},{name:"uKqW",type:"int"},{name:"uKq0",type:"int"},{name:"uHd",type:"int"},{name:"uSliceRows",type:"int"},{name:"uKqSlice",type:"int"},{name:"uRow0",type:"int"}],groups:e=>[Math.ceil(e.height/16),Math.ceil(e.width/16)]}}function Wu(t){let e=t.keyHeadDim/4,n=t.valueHeadDim/4,i=t.rows??8,s=i/4,r=t.keyHeadDim/i;if(e!==n||![4,8,16].includes(i)||t.keyHeadDim%i||n%4||4*r>256)throw new Error(`No native recurrence for heads of ${t.keyHeadDim}.`);let o=(1/Math.sqrt(t.keyHeadDim)).toFixed(9),a=Array.from({length:s},(f,p)=>p),u=Array.from({length:i},(f,p)=>p),c=f=>`k${f>>2}.${"xyzw"[f&3]}`,h=f=>`q${f>>2}.${"xyzw"[f&3]}`;return{code:`
struct Uni { rect: vec4<u32>, k4: i32, h4: i32, bax: i32, splitIn: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tS: texture_2d<f32>;
@group(0) @binding(2) var tQKV: texture_2d<f32>;
@group(0) @binding(3) var tBA: texture_2d<f32>;
@group(0) @binding(4) var tA: texture_2d<f32>;
@group(0) @binding(5) var tDt: texture_2d<f32>;
@group(0) @binding(6) var out0: texture_storage_2d<rgba32float, write>;
@group(0) @binding(7) var out1: texture_storage_2d<rgba32float, write>;
var<workgroup> nq: array<f32, ${4*r}>;
var<workgroup> nk: array<f32, ${4*r}>;
var<workgroup> rkv: array<vec4<f32>, ${4*r}>;
var<workgroup> rqs: array<vec4<f32>, ${4*r}>;
var<workgroup> rqk: array<f32, ${4*r}>;
fn pf(x: i32) -> vec4<f32> {
  var a = vec4<f32>(0.0);
  for (var k = 0; k < 16; k++) { if (k >= u.splitIn) { break; } a += textureLoad(tBA, vec2<i32>(x, k), 0); }
  return a;
}
@compute @workgroup_size(${r}, 4)
fn main(@builtin(local_invocation_id) l: vec3<u32>, @builtin(workgroup_id) w: vec3<u32>) {
  let c = i32(l.x);
  let slot = i32(l.y) * ${r} + c;
  let x = i32(w.x) * 4 + i32(l.y);
  let h = x / ${n};
  let kb = h * ${e};
  // The head's q and k norms, then this thread's ${i} keys.
${a.map(f=>`  let qr${f} = textureLoad(tQKV, vec2<i32>(kb + ${s} * c + ${f}, 0), 0);
  let kr${f} = textureLoad(tQKV, vec2<i32>(u.k4 + kb + ${s} * c + ${f}, 0), 0);`).join(`
`)}
  nq[slot] = ${a.map(f=>`dot(qr${f}, qr${f})`).join(" + ")};
  nk[slot] = ${a.map(f=>`dot(kr${f}, kr${f})`).join(" + ")};
  workgroupBarrier();
  var sq = 0.0;
  var sk = 0.0;
  for (var i = 0; i < ${r}; i++) { sq += nq[i32(l.y) * ${r} + i]; sk += nk[i32(l.y) * ${r} + i]; }
  let invq = inverseSqrt(sq + 1e-6);
  let invk = inverseSqrt(sk + 1e-6);
${a.map(f=>`  let q${f} = qr${f} * invq * ${o};
  let k${f} = kr${f} * invk;`).join(`
`)}
  let r0 = ${i} * c;
${u.map(f=>`  let s${f} = textureLoad(tS, vec2<i32>(x, r0 + ${f}), 0);`).join(`
`)}
  rkv[slot] = ${u.map(f=>`s${f} * ${c(f)}`).join(" + ")};
  rqs[slot] = ${u.map(f=>`s${f} * ${h(f)}`).join(" + ")};
  rqk[slot] = ${a.map(f=>`dot(q${f}, k${f})`).join(" + ")};
  workgroupBarrier();
  var kv = vec4<f32>(0.0);
  var qs = vec4<f32>(0.0);
  var qk = 0.0;
  for (var i = 0; i < ${r}; i++) { let j = i32(l.y) * ${r} + i; kv += rkv[j]; qs += rqs[j]; qk += rqk[j]; }
  let g = h >> 2u;
  let beta = (1.0 / (1.0 + exp(-pf(u.bax + g))))[h & 3];
  let t = pf(u.bax + u.h4 + g) + textureLoad(tDt, vec2<i32>(g, 0), 0);
  let softplus = max(t, vec4<f32>(0.0)) + log(1.0 + exp(-abs(t)));
  let decay = exp(textureLoad(tA, vec2<i32>(g, 0), 0) * softplus)[h & 3];
  let v = textureLoad(tQKV, vec2<i32>(2 * u.k4 + x, 0), 0);
  let d = beta * (v - decay * kv);
  if (c == 0) { textureStore(out0, vec2<i32>(x, 0), decay * qs + qk * d); }
${u.map(f=>`  textureStore(out1, vec2<i32>(x, r0 + ${f}), decay * s${f} + ${c(f)} * d);`).join(`
`)}
}`,inputs:[{name:"uS",kind:"f"},{name:"uQKV",kind:"f"},{name:"uBA",kind:"f"},{name:"uA",kind:"f"},{name:"uDt",kind:"f"}],uniforms:[{name:"uK4",type:"int"},{name:"uH4",type:"int"},{name:"uBAx",type:"int"},{name:"uSplitIn",type:"int"}],groups:f=>[f.width/4,1]}}function Hu(t){let e=t.keyHeadDim,n=e/4,i=t.valueHeadDim/4;if(e>256||t.chunk>e||e%4||t.valueHeadDim%4)throw new Error(`No chunk loop for ${e} key dims and chunks of ${t.chunk}.`);return{code:`
struct Uni { rect: vec4<u32>, k4: i32, c0: i32, c1: i32, first: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tS: texture_2d<f32>;
@group(0) @binding(2) var tU: texture_2d<f32>;
@group(0) @binding(3) var tW: texture_2d<f32>;
@group(0) @binding(4) var tOi: texture_2d<f32>;
@group(0) @binding(5) var tQp: texture_2d<f32>;
@group(0) @binding(6) var tQK: texture_2d<f32>;
@group(0) @binding(7) var tCum: texture_2d<f32>;
@group(0) @binding(8) var outO: texture_storage_2d<rgba32float, write>;
@group(0) @binding(9) var outS: texture_storage_2d<rgba32float, write>;
var<workgroup> S: array<vec4<f32>, ${e}>;
var<workgroup> D: array<vec4<f32>, ${t.chunk}>;
fn G(h: i32, r: i32) -> f32 { return textureLoad(tCum, vec2<i32>(h >> 2u, r), 0)[h & 3]; }
@compute @workgroup_size(${e})
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let x = i32(w.x + u.rect.x);
  let k = i32(l);
  let h = x / ${i};
  let kb = h * ${n};
  let kc = h * ${e} + k;
  S[k] = textureLoad(tS, vec2<i32>(x, k), 0);
  workgroupBarrier();
  var c0 = u.c0;
  while (c0 < u.c1) {
    let c1 = min(c0 + select(${t.chunk}, u.first, c0 == 0), u.c1);
    if (k < c1 - c0) {
      let t = c0 + k;
      var ws = vec4<f32>(0.0);
      var qs = vec4<f32>(0.0);
      for (var i = 0; i < ${n}; i++) {
        let wv = textureLoad(tW, vec2<i32>(kb + i, t), 0);
        let q = textureLoad(tQp, vec2<i32>(kb + i, t), 0);
        let s0 = S[4 * i];
        let s1 = S[4 * i + 1];
        let s2 = S[4 * i + 2];
        let s3 = S[4 * i + 3];
        ws += s0 * wv.x + s1 * wv.y + s2 * wv.z + s3 * wv.w;
        qs += s0 * q.x + s1 * q.y + s2 * q.z + s3 * q.w;
      }
      D[k] = textureLoad(tU, vec2<i32>(x, t), 0) - ws;
      textureStore(outO, vec2<i32>(x, t), textureLoad(tOi, vec2<i32>(x, t), 0) + qs);
    }
    workgroupBarrier();
    let last = G(h, c1 - 1);
    var acc = exp(last) * S[k];
    for (var s = c0; s < c1; s++) {
      let kk = textureLoad(tQK, vec2<i32>(u.k4 + (kc >> 2u), s), 0)[kc & 3];
      acc += exp(last - G(h, s)) * kk * D[s - c0];
    }
    // (Its own row: the others read theirs alone here, and all of them only after the barrier.)
    S[k] = acc;
    workgroupBarrier();
    c0 = c1;
  }
  textureStore(outS, vec2<i32>(x, k), S[k]);
}
`,inputs:[{name:"uS",kind:"f"},{name:"uU",kind:"f"},{name:"uW",kind:"f"},{name:"uOi",kind:"f"},{name:"uQp",kind:"f"},{name:"uQK",kind:"f"},{name:"uCum",kind:"f"}],uniforms:[{name:"uK4",type:"int"},{name:"uC0",type:"int"},{name:"uC1",type:"int"},{name:"uFirst",type:"int"}],groups:r=>[r.width,1]}}function Qu(){return{code:`
struct Uni { rect: vec4<u32>, kb: i32, h: i32, rowTexels: i32, width: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tA: texture_2d<u32>;
@group(0) @binding(2) var tS: texture_2d<f32>;
@group(0) @binding(3) var<storage, read> bW: array<vec4<u32>>;
@group(0) @binding(4) var out0: texture_storage_2d<rgba32uint, write>;
fn lo(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.x), unpack2x16float(w.y)); }
fn hi(w: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(w.z), unpack2x16float(w.w)); }
fn s8(w: u32) -> vec4<f32> { return vec4<f32>(bitcast<vec4<i32>>(vec4<u32>(w) << vec4<u32>(24u, 16u, 8u, 0u)) >> vec4<u32>(24u)); }
fn row(q0: vec4<u32>, q1: vec4<u32>, A0: vec4<f32>, A1: vec4<f32>, A2: vec4<f32>, A3: vec4<f32>, A4: vec4<f32>, A5: vec4<f32>, A6: vec4<f32>, A7: vec4<f32>) -> f32 {
  return dot(s8(q0.x), A0) + dot(s8(q0.y), A1) + dot(s8(q0.z), A2) + dot(s8(q0.w), A3) + dot(s8(q1.x), A4) + dot(s8(q1.y), A5) + dot(s8(q1.z), A6) + dot(s8(q1.w), A7);
}
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let c = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let d = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(c.xy), pack2x16float(c.zw), pack2x16float(d.xy), pack2x16float(d.zw));
}
@compute @workgroup_size(64, 1)
fn main(@builtin(global_invocation_id) id: vec3<u32>) {
  if (id.x >= u.rect.z || id.y >= u.rect.w) { return; }
  let g = i32(id.x + u.rect.x);
  let y = i32(id.y + u.rect.y);
  let col = g / u.h;
  let gr = g - col * u.h;
  let base = (gr * u.width + col * u.rowTexels) / 4;
  let sx = col * u.kb;
  var acc = array<vec4<f32>, 2>(vec4<f32>(0.0), vec4<f32>(0.0));
  for (var kb = 0; kb < u.kb; kb++) {
    let d = textureLoad(tS, vec2<i32>(sx + kb, gr), 0);
${[0,1,2,3,4,5,6,7].map(e=>`    let q${e} = bW[base + kb * 8 + ${e}];`).join(`
`)}
    for (var tt = 0; tt < 2; tt++) {
      let m = 2 * y + tt;
${[0,1,2,3].map(e=>`      let a${e} = textureLoad(tA, vec2<i32>(kb * 4 + ${e}, m), 0);`).join(`
`)}
      let A0 = lo(a0); let A1 = hi(a0); let A2 = lo(a1); let A3 = hi(a1); let A4 = lo(a2); let A5 = hi(a2); let A6 = lo(a3); let A7 = hi(a3);
      acc[tt] += d * vec4<f32>(row(q0, q1, A0, A1, A2, A3, A4, A5, A6, A7), row(q2, q3, A0, A1, A2, A3, A4, A5, A6, A7), row(q4, q5, A0, A1, A2, A3, A4, A5, A6, A7), row(q6, q7, A0, A1, A2, A3, A4, A5, A6, A7));
    }
  }
  textureStore(out0, vec2<i32>(g, y), h2(acc[0], acc[1]));
}`,inputs:[{name:"uA",kind:"u"},{name:"uS",kind:"f"}],buffers:[{name:"uW"}],uniforms:[{name:"uKb",type:"int"},{name:"uH",type:"int"},{name:"uRowTexels",type:"int"},{name:"uWidth",type:"int"}],groups:e=>[Math.ceil(e.width/64),e.height]}}function Vu(t){let e=t.rowGroups??1,[n,i]=e>1?[8,8]:[16,4],s=Array.from({length:e},(u,c)=>c),r=[0,1,2,3],o=u=>`    {
${s.map(c=>`      let w${c}_0 = ${u}(W${c}_0); let w${c}_1 = ${u}(W${c}_1); let w${c}_2 = ${u}(W${c}_2); let w${c}_3 = ${u}(W${c}_3);`).join(`
`)}
${r.map(c=>`      { let a = ${u}(A${c});
${s.map(h=>`        acc${c}_${h} += vec4<f32>(dot(w${h}_0, a), dot(w${h}_1, a), dot(w${h}_2, a), dot(w${h}_3, a));`).join(`
`)}
      }`).join(`
`)}
    }`;return{code:`
struct Uni { rect: vec4<u32>, kq: i32, kqW: i32, kq0: i32, hd: i32, sliceRows: i32, kqSlice: i32, row0: i32, stride: i32 }
@group(0) @binding(0) var<uniform> u: Uni;
@group(0) @binding(1) var tA: texture_2d<u32>;
@group(0) @binding(2) var<storage, read> bW: array<vec4<u32>>;
@group(0) @binding(3) var out0: texture_storage_2d<rgba32uint, write>;
@group(0) @binding(4) var out1: texture_storage_2d<rgba32uint, write>;
fn lo(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.x), unpack2x16float(v.y)); }
fn hi(v: vec4<u32>) -> vec4<f32> { return vec4<f32>(unpack2x16float(v.z), unpack2x16float(v.w)); }
fn packH2(a0: vec4<f32>, b0: vec4<f32>) -> vec4<u32> {
  let a = clamp(a0, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let b = clamp(b0, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(a.xy), pack2x16float(a.zw), pack2x16float(b.xy), pack2x16float(b.zw));
}
@compute @workgroup_size(${n}, ${i})
fn main(@builtin(global_invocation_id) id: vec3<u32>) {
  // x: the rectangle's rows (absolute: the pacing may cut it into bands), y: its row groups, ${e} a thread.
  if (id.x >= u.rect.w || id.y * ${e}u >= u.rect.z) { return; }
  let y = i32(id.x + u.rect.y);
  let g0 = i32(id.y * ${e}u + u.rect.x);
  let slice = y / u.sliceRows;
  let m0 = 4 * (y - slice * u.sliceRows);
  let kq0 = slice * u.kqSlice;
${s.map(u=>`  let ok${u} = ${u===0?"true":`g0 + ${u} < i32(u.rect.x + u.rect.z)`};
  let row${u} = 4 * ${u===0?"g0":`select(g0, g0 + ${u}, ok${u})`} - u.row0;
  let c${u} = row${u} / u.hd;
  let wb${u} = (row${u} - c${u} * u.hd) * u.stride + ((c${u} * u.kqW - u.kq0 + kq0) >> 1u);
${r.map(c=>`  var acc${c}_${u} = vec4<f32>(0.0);`).join(`
`)}`).join(`
`)}
  ${t.trips>0?"":"let trips = (min(u.kq, kq0 + u.kqSlice) - kq0) >> 1u;"}
  for (var it = 0; it < ${t.trips>0?t.trips:"trips"}; it++) {
    let ta = (kq0 >> 1u) + it;
${s.map(u=>`    let W${u}_0 = bW[wb${u} + it]; let W${u}_1 = bW[wb${u} + it + u.stride]; let W${u}_2 = bW[wb${u} + it + 2 * u.stride]; let W${u}_3 = bW[wb${u} + it + 3 * u.stride];`).join(`
`)}
${r.map(u=>`    let A${u} = textureLoad(tA, vec2<i32>(ta, m0 + ${u}), 0);`).join(`
`)}
${o("lo")}
${o("hi")}
  }
${s.map(u=>`  if (ok${u}) {
    textureStore(out0, vec2<i32>(g0 + ${u}, y), packH2(acc0_${u}, acc1_${u}));
    textureStore(out1, vec2<i32>(g0 + ${u}, y), packH2(acc2_${u}, acc3_${u}));
  }`).join(`
`)}
}`,inputs:[{name:"uA",kind:"u"}],buffers:[{name:"uW"}],uniforms:[{name:"uKq",type:"int"},{name:"uKqW",type:"int"},{name:"uKq0",type:"int"},{name:"uHd",type:"int"},{name:"uSliceRows",type:"int"},{name:"uKqSlice",type:"int"},{name:"uRow0",type:"int"},{name:"uStride",type:"int"}],groups:u=>[Math.ceil(u.height/n),Math.ceil(u.width/(i*e))]}}var En=64;function Yr(t){return t.streams===4&&t.texels%(2*En)===0}function Xu(t){let e=t.texels,n=e/En;if(!Yr({texels:e,streams:4}))throw new Error(`No stream site kernel for ${e} texels a stream.`);return{code:`
struct U { rect: vec4<u32>, eps: f32, streamEps: f32 }
@group(0) @binding(0) var<uniform> u: U;
@group(0) @binding(1) var tS: texture_2d<f32>;
@group(0) @binding(2) var tMix: texture_2d<f32>;
@group(0) @binding(3) var tBase: texture_2d<f32>;
@group(0) @binding(4) var tChart: texture_2d<f32>;
@group(0) @binding(5) var tNorm: texture_2d<f32>;
@group(0) @binding(6) var out0: texture_storage_2d<rgba32uint, write>;
@group(0) @binding(7) var out1: texture_storage_2d<rgba32float, write>;
const T = ${e};
var<workgroup> gram0: array<vec4<f32>, ${En}>;
var<workgroup> gram1: array<vec4<f32>, ${En}>;
var<workgroup> gram2: array<vec4<f32>, ${En}>;
var<workgroup> chart: array<f32, 16>;
var<workgroup> sharedPre: vec4<f32>;
var<workgroup> sharedInv: f32;
fn sig(x: vec4<f32>) -> vec4<f32> { return 1.0 / (1.0 + exp(-x)); }
fn h2(a: vec4<f32>, b: vec4<f32>) -> vec4<u32> {
  let x = clamp(a, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  let z = clamp(b, vec4<f32>(-65504.0), vec4<f32>(65504.0));
  return vec4<u32>(pack2x16float(x.xy), pack2x16float(x.zw), pack2x16float(z.xy), pack2x16float(z.zw));
}
/* The selector's row group i for token m, with its biases. */
fn mix(i: i32, m: i32, scale: f32) -> vec4<f32> {
  return textureLoad(tMix, vec2<i32>(i, m), 0) * scale + textureLoad(tBase, vec2<i32>(i, 0), 0);
}
@compute @workgroup_size(${En})
fn main(@builtin(local_invocation_index) l: u32, @builtin(workgroup_id) w: vec3<u32>) {
  let m = i32(u.rect.y + w.y);
  // The streams' texels (each thread its own) and their dot products.
  var keep: array<vec4<f32>, ${4*n}>;
  var g0 = vec4<f32>(0.0);
  var g1 = vec4<f32>(0.0);
  var g2 = vec4<f32>(0.0);
  for (var i = 0; i < ${n}; i++) {
    let c = i32(l) * ${n} + i;
    let s0 = textureLoad(tS, vec2<i32>(c, m), 0);
    let s1 = textureLoad(tS, vec2<i32>(T + c, m), 0);
    let s2 = textureLoad(tS, vec2<i32>(2 * T + c, m), 0);
    let s3 = textureLoad(tS, vec2<i32>(3 * T + c, m), 0);
    keep[4 * i] = s0;
    keep[4 * i + 1] = s1;
    keep[4 * i + 2] = s2;
    keep[4 * i + 3] = s3;
    g0 += vec4<f32>(dot(s0, s0), dot(s0, s1), dot(s0, s2), dot(s0, s3));
    g1 += vec4<f32>(dot(s1, s1), dot(s1, s2), dot(s1, s3), dot(s2, s2));
    g2 += vec4<f32>(dot(s2, s3), dot(s3, s3), 0.0, 0.0);
  }
  gram0[l] = g0;
  gram1[l] = g1;
  gram2[l] = g2;
  workgroupBarrier();
  for (var s = ${En>>1}u; s > 0u; s >>= 1u) {
    if (l < s) {
      gram0[l] += gram0[l + s];
      gram1[l] += gram1[l + s];
      gram2[l] += gram2[l + s];
    }
    workgroupBarrier();
  }
  let G0 = gram0[0];
  let G1 = gram1[0];
  let G2 = gram2[0];
  // The selector read the streams as they are: over all four's RMS here.
  let scale = inverseSqrt((G0.x + G1.x + G1.w + G2.y) / f32(16 * T) + u.streamEps);
  // The chart's 16 rows (see raon-kernels.ts's streamCoefficients), a thread each.
  if (l < 16u) {
    var a = 0.0;
    for (var i = 0; i < 5; i++) { a += dot(textureLoad(tChart, vec2<i32>(i, i32(l)), 0), mix(i, m, scale)); }
    chart[l] = a;
  }
  workgroupBarrier();
  if (l < 4u) {
    // The mixing matrix's column for stream l: e / rho + c0, rho = 1 + max(e \xB7 r) over all four.
    var rho = 0.0;
    var mine = vec4<f32>(0.0);
    for (var s = 0u; s < 4u; s++) {
      let e = vec4<f32>(chart[4u * s], chart[4u * s + 1u], chart[4u * s + 2u], chart[4u * s + 3u]);
      let er = e * textureLoad(tChart, vec2<i32>(i32(s), 16), 0);
      rho = max(rho, max(max(er.x, er.y), max(er.z, er.w)));
      if (s == l) { mine = e; }
    }
    textureStore(out1, vec2<i32>(2 + i32(l), m), mine / (1.0 + rho) + textureLoad(tChart, vec2<i32>(i32(l), 17), 0));
  }
  if (l == 4u) { textureStore(out1, vec2<i32>(1, m), sig(mix(1, m, scale))); }
  if (l == 5u) {
    let pre = sig(mix(0, m, scale));
    textureStore(out1, vec2<i32>(0, m), pre);
    let q = pre.x * pre.x * G0.x + pre.y * pre.y * G1.x + pre.z * pre.z * G1.w + pre.w * pre.w * G2.y
      + 2.0 * (pre.x * pre.y * G0.y + pre.x * pre.z * G0.z + pre.x * pre.w * G0.w
        + pre.y * pre.z * G1.y + pre.y * pre.w * G1.z + pre.z * pre.w * G2.x);
    sharedPre = pre;
    sharedInv = inverseSqrt(max(q, 0.0) / f32(4 * T) + u.eps);
  }
  workgroupBarrier();
  let pre = sharedPre;
  let inv = sharedInv;
  for (var i = 0; i < ${n}; i += 2) {
    let c = i32(l) * ${n} + i;
    let a = pre.x * keep[4 * i] + pre.y * keep[4 * i + 1] + pre.z * keep[4 * i + 2] + pre.w * keep[4 * i + 3];
    let b = pre.x * keep[4 * i + 4] + pre.y * keep[4 * i + 5] + pre.z * keep[4 * i + 6] + pre.w * keep[4 * i + 7];
    textureStore(out0, vec2<i32>(c / 2, m), h2(a * inv * textureLoad(tNorm, vec2<i32>(c, 0), 0), b * inv * textureLoad(tNorm, vec2<i32>(c + 1, 0), 0)));
  }
}`,inputs:[{name:"uS",kind:"f"},{name:"uMix",kind:"f"},{name:"uBase",kind:"f"},{name:"uChart",kind:"f"},{name:"uNorm",kind:"f"}],uniforms:[{name:"uEps",type:"float"},{name:"uStreamEps",type:"float"}],groups:s=>[1,s.height]}}var kv=[32,En];var tl={};xu(tl,{CHUNK_ARGMAX:()=>lc,CHUNK_ARGMAX_AT:()=>ps,CHUNK_ARGMAX_ROWS:()=>uc,CHUNK_BY_RANK:()=>ao,CHUNK_GATHER:()=>cc,CHUNK_MAX:()=>ac,CHUNK_MAX_AT:()=>ro,CHUNK_RANK:()=>oo,COPY:()=>Zn,COPY_POSITIONS:()=>ds,COPY_ROWS:()=>Jn,EMBED_Q6_EXPANDED:()=>el,EMBED_Q6_EXPANDED_WORDS:()=>Zc,EMBED_Q6_K:()=>kc,EMBED_Q6_K_WORDS:()=>vc,EMBED_Q6_K_WORDS_ORDERED:()=>yc,EMBED_Q6_SPLIT:()=>xc,EXPAND_Q6_BYTES:()=>hc,EXPAND_Q6_WORDS:()=>fc,H2_TO_F16:()=>Zu,H2_TO_F32:()=>Tn,HEADER:()=>j,HEAD_SUM:()=>ec,MATMUL_Q6_K_HEAD:()=>pc,MATMUL_Q6_K_HEAD_SPLIT:()=>dc,NORM_TO_F16:()=>nc,NORM_TO_H2:()=>tc,ORDER_Q6_WORDS:()=>bc,PAIR_TO_F32:()=>Zr,REDUCE_SWIGLU:()=>Jr,RMS_PARTS:()=>st,ROPE_LOW:()=>tt,SWIGLU:()=>io,SWIGLU_F16:()=>ic,addNormed:()=>Ec,addScaled:()=>Tc,attend:()=>qc,attendChunk:()=>Hc,attendCombine:()=>Qc,attendPanel:()=>Vc,attendPanelCombine:()=>Xc,convFused:()=>Rc,convPrefixes:()=>Cc,convState:()=>ho,dequantBytes:()=>Gc,dequantRgba4:()=>zc,embed:()=>Ac,embedFold:()=>Yc,fromPartials:()=>Ic,fromQuad:()=>Uc,headPrep:()=>gs,headQ6Split:()=>wc,headRgba4:()=>Sc,linChunkOut:()=>Ti,linChunkState:()=>ys,linConv:()=>fo,linConvFused:()=>go,linConvState:()=>ti,linCum:()=>Dc,linDelta:()=>mo,linDeltaFused:()=>Bc,linGates:()=>Oc,linGram:()=>xo,linNorm:()=>ws,linPrep:()=>po,linQO:()=>vs,linSolve:()=>vo,linState:()=>wo,linUW:()=>xs,matmul:()=>ms,matmulF16:()=>jc,matmulPair:()=>_c,matmulQ6KHeadWords:()=>gc,matmulQuad:()=>Lc,matmulSplitRgba4:()=>$c,q6ExpandedHead:()=>Jc,rmsOfAdd:()=>Mc,rmsPartial:()=>Ei,scores:()=>Pc,shortConv:()=>Fc,values:()=>Nc,withChunks:()=>ei,withPackedScales:()=>Kc,withPairSplit:()=>Wc,withRms:()=>hn,withSplit:()=>Mi});var j=`#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
precision highp usampler2D;
precision highp isampler2D;
/* Halves of an h2 texel: elements 0..3 and 4..7. */
vec4 h2lo(uvec4 u) { return vec4(unpackHalf2x16(u.x), unpackHalf2x16(u.y)); }
vec4 h2hi(uvec4 u) { return vec4(unpackHalf2x16(u.z), unpackHalf2x16(u.w)); }
/* Clamped to half's range: overflow saturates alike on every GPU (the spec
   leaves packHalf2x16 of a too-large value to the implementation). */
uvec4 packH2(vec4 a, vec4 b) {
  a = clamp(a, -65504.0, 65504.0);
  b = clamp(b, -65504.0, 65504.0);
  return uvec4(packHalf2x16(a.xy), packHalf2x16(a.zw), packHalf2x16(b.xy), packHalf2x16(b.zw));
}
/* Component i of v, as a select: some compilers get v[i] wrong when i
   varies by fragment. */
float comp(vec4 v, int i) { return i == 0 ? v.x : i == 1 ? v.y : i == 2 ? v.z : v.w; }
uint comp(uvec4 v, int i) { return i == 0 ? v.x : i == 1 ? v.y : i == 2 ? v.z : v.w; }
/* Texel x (features 4x..4x+3) of token m in a pair tensor. */
uniform int uPairSplit;
uniform int uSliceStride;
vec4 pf(highp usampler2D s, int x, int m) {
  // A K-split prompt matmul stacks its uPairSplit slices, uSliceStride
  // rows apart.
  vec4 acc = vec4(0.0);
  for (int k = 0; k < max(uPairSplit, 1); k++) {
    uvec4 u = texelFetch(s, ivec2(x, (m >> 1) + k * uSliceStride), 0);
    acc += (m & 1) == 0 ? h2lo(u) : h2hi(u);
  }
  return acc;
}
/*
 * The same from a 4-token matmul's two outputs (see matmulQuad): tokens
 * 4q, 4q + 1 in a, 4q + 2, 4q + 3 in b, row q (plus its K-slices).
 */
vec4 pfq(highp usampler2D a, highp usampler2D b, int x, int m) {
  vec4 acc = vec4(0.0);
  int row = m >> 2;
  bool second = ((m >> 1) & 1) == 1;
  for (int k = 0; k < max(uPairSplit, 1); k++) {
    ivec2 p = ivec2(x, row + k * uSliceStride);
    uvec4 u = second ? texelFetch(b, p, 0) : texelFetch(a, p, 0);
    acc += (m & 1) == 0 ? h2lo(u) : h2hi(u);
  }
  return acc;
}
/* The same from a split matmul's uSplitIn partial sums (row m \xB7 uSplitIn + s). */
uniform int uSplitIn;
vec4 pf(highp sampler2D s, int x, int m) {
  // A constant bound, so the loop unrolls and the reads go out together.
  vec4 acc = vec4(0.0);
  for (int k = 0; k < 16; k++) {
    if (k >= uSplitIn) break;
    acc += texelFetch(s, ivec2(x, m * uSplitIn + k), 0);
  }
  return acc;
}

`;function we(t){let e=new Map;return Object.assign((...i)=>{let s=JSON.stringify(i),r=e.get(s);return r===void 0&&(r=t(...i),e.set(s,r)),r},{source:t.toString()})}function _v(t){let e=t.precision==="mediump"?"mediump ":"",n=[0,1,2,3],i=[],s=u=>i.push(`    ${u}`);t.packed?(s("uvec4 sz = texelFetch(uS, ivec2(sx + kb, gr), 0);"),s("vec4 d = h2lo(sz);"),s("vec4 z = h2hi(sz);")):(s("vec4 d = texelFetch(uS, ivec2(sx + kb, gr), 0);"),t.zeros&&s("vec4 z = vec4(texelFetch(uZ, ivec2(sx + kb, gr), 0));"));let r=t.normed==="prescaled"?"uAOff + ":"";for(let u of[0,1,2,3])s(`uvec4 a${u} = texelFetch(uA, ivec2(${r}kb * 4 + ${u}, m), 0);`),s(`${e}vec4 A${2*u} = h2lo(a${u});`),s(`${e}vec4 A${2*u+1} = h2hi(a${u});`);if(t.bits===4){s(`${e}float sa = dot(A0 + A1 + A2 + A3 + A4 + A5 + A6 + A7, vec4(1.0));`);for(let u of n){s("{"),t.bytes||s(`  uvec4 w = texelFetch(uW, ivec2(wx + kb * 4 + ${u}, gr), 0);`),s(`  ${e}float b = 0.0;`);for(let h of[0,1,2,3]){let l="xyzw"[h];t.bytes?(s(t.unorm?`  { ${e}vec4 B = floor(texelFetch(uW, ivec2(wx + kb * 16 + ${u*4+h}, gr), 0) * 255.0 + 0.5);`:`  { ${e}vec4 B = vec4(texelFetch(uW, ivec2(wx + kb * 16 + ${u*4+h}, gr), 0));`),s(`    ${e}vec4 hi = floor(B * 0.0625);`),s(`    ${e}vec4 lo = B - 16.0 * hi;`)):(s(`  { ${e}vec4 lo = vec4((uvec4(w.${l}) >> uvec4(0u, 8u, 16u, 24u)) & 15u);`),s(`    ${e}vec4 hi = vec4((uvec4(w.${l}) >> uvec4(4u, 12u, 20u, 28u)) & 15u);`)),s(`    b += dot(lo, A${h}) + dot(hi, A${h+4}); }`)}let c=t.zeros||t.packed?`z.${"xyzw"[u]}`:"8.0";s(`  acc.${"xyzw"[u]} += d.${"xyzw"[u]} * (float(b) - ${c} * float(sa));`),s("}")}}else for(let u of n){s("{"),t.bytes||(s(`  uvec4 w0 = texelFetch(uW, ivec2(wx + kb * 8 + ${u*2}, gr), 0);`),s(`  uvec4 w1 = texelFetch(uW, ivec2(wx + kb * 8 + ${u*2+1}, gr), 0);`)),s(`  ${e}float b = 0.0;`);for(let c of[0,1,2,3,4,5,6,7])if(t.bytes)s(`  { ${e}vec4 q = vec4(texelFetch(uW, ivec2(wx + kb * 32 + ${u*8+c}, gr), 0)); b += dot(q, A${c}); }`);else{let h=`w${c>>2}.${"xyzw"[c&3]}`;s(`  { ${e}vec4 q = vec4(ivec4(uvec4(${h}) << uvec4(24u, 16u, 8u, 0u)) >> 24); b += dot(q, A${c}); }`)}s(`  acc.${"xyzw"[u]} += d.${"xyzw"[u]} * float(b);`),s("}")}let o=t.wrap?`int m = y / uLogitRows;
  y -= m * uLogitRows;
  int g = y * uOutW + x;
  if (g >= uG) { o = vec4(0.0); return; }
  int kb0 = 0;
  int kb1 = uKb;`:t.split?`int g = x${t.offset?" - uGx0":""};
  int m = y / uSplit;
  int slice = y - m * uSplit;
  int kb0 = slice * uKbSlice;
  int kb1 = min(uKb, kb0 + uKbSlice);`:`int g = x;
  int m = y;
  int kb0 = 0;
  int kb1 = uKb;`,a=t.bytes&&t.bits===8?"isampler2D":t.unorm?"sampler2D":"usampler2D";return`${j}${t.normed==="prescaled"?`${ln}
uniform int uAOff;`:""}
${t.offset?"uniform int uGx0;":""}
uniform usampler2D uA;
uniform ${a} uW;
uniform ${t.packed?"usampler2D":"sampler2D"} uS;
${t.zeros&&!t.packed?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uG;
uniform int uOutW;
uniform int uLogitRows;
uniform int uSplit;
uniform int uKbSlice;
out ${t.pair?"uvec4":"vec4"} o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  ${t.pair?`vec4 r0 = vec4(0.0);
  for (int tt = 0; tt < 2; tt++) {
  int g = x;
  int m = 2 * y + tt;
  int kb0 = 0;
  int kb1 = uKb;`:o}
  int col = g / uH;
  int gr = g - col * uH;
  int wx = col * uRowTexels;
  int sx = col * uKb;
  vec4 acc = vec4(0.0);
  for (int kb = kb0; kb < kb1; kb++) {
${i.join(`
`)}
  }
  ${t.pair?`if (tt == 0) r0 = acc;
  else o = packH2(r0, acc);
  }`:t.normed==="prescaled"?"o = acc * (rmsScale(m) * 32.0);":"o = acc;"}
}`}function $v(t){let e=[],n=i=>e.push(`    ${i}`);n("vec4 d = texelFetch(uS, ivec2(sx + kb, gr), 0);"),n(t.zeros?"vec4 z = vec4(texelFetch(uZ, ivec2(sx + kb, gr), 0));":"const vec4 z = vec4(8.0);"),n("vec4 b0 = vec4(0.0); vec4 b1 = vec4(0.0); float s0 = 0.0; float s1 = 0.0;");for(let i=0;i<8;i++){n("{");for(let r of[0,1,2,3])n(`  vec4 w${r} = texelFetch(uW, ivec2(wx + kb * 32 + ${r*8+i}, gr), 0).wzyx;`);let s=i&1?"h2hi":"h2lo";for(let r of[0,1])n(`  { vec4 a = ${s}(texelFetch(uA, ivec2(kb * 4 + ${i>>1}, m0 + ${r}), 0));`),n(`    s${r} += dot(a, vec4(1.0));`),n(`    b${r} += vec4(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a)); }`);n("}")}return n("acc0 += d * (15.0 * b0 - z * s0);"),n("acc1 += d * (15.0 * b1 - z * s1);"),`${j}
uniform usampler2D uA;
uniform sampler2D uW;
uniform sampler2D uS;
${t.zeros?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uSliceRows;
uniform int uKbSlice;
out uvec4 o;
void main() {
  // K split into slices stacked in the output: slice s's partial sums for
  // pair row py are at row s \xB7 uSliceRows + py (pf adds them up).
  int g = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int slice = y / uSliceRows;
  int m0 = 2 * (y - slice * uSliceRows);
  int kb0 = slice * uKbSlice;
  int kb1 = min(uKb, kb0 + uKbSlice);
  int col = g / uH;
  int gr = g - col * uH;
  int wx = col * uRowTexels;
  int sx = col * uKb;
  vec4 acc0 = vec4(0.0);
  vec4 acc1 = vec4(0.0);
  for (int kb = kb0; kb < kb1; kb++) {
${e.join(`
`)}
  }
  o = packH2(acc0, acc1);
}`}function Sv(t){let e=[],n=i=>e.push(`    ${i}`);n("vec4 d = texelFetch(uS, ivec2(sx + kb, gr), 0);"),n(t.zeros?"vec4 z = vec4(texelFetch(uZ, ivec2(sx + kb, gr), 0));":"const vec4 z = vec4(8.0);"),n("vec4 b0 = vec4(0.0); vec4 b1 = vec4(0.0); vec4 b2 = vec4(0.0); vec4 b3 = vec4(0.0);"),n("float s0 = 0.0; float s1 = 0.0; float s2 = 0.0; float s3 = 0.0;");for(let i=0;i<8;i++){n("{");for(let r of[0,1,2,3])n(`  vec4 w${r} = texelFetch(uW, ivec2(wx + kb * 32 + ${r*8+i}, gr), 0).wzyx;`);let s=i&1?"h2hi":"h2lo";for(let r of[0,1,2,3])n(`  { vec4 a = ${s}(texelFetch(uA, ivec2(kb * 4 + ${i>>1}, m0 + ${r}), 0));`),n(`    s${r} += dot(a, vec4(1.0));`),n(`    b${r} += vec4(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a)); }`);n("}")}for(let i of[0,1,2,3])n(`acc${i} += d * (15.0 * b${i} - z * s${i});`);return`${j}
uniform usampler2D uA;
uniform sampler2D uW;
uniform sampler2D uS;
${t.zeros?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uSliceRows;
uniform int uKbSlice;
layout(location = 0) out uvec4 o0;
layout(location = 1) out uvec4 o1;
void main() {
  int g = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int slice = y / uSliceRows;
  int m0 = 4 * (y - slice * uSliceRows);
  int kb0 = slice * uKbSlice;
  int kb1 = min(uKb, kb0 + uKbSlice);
  int col = g / uH;
  int gr = g - col * uH;
  int wx = col * uRowTexels;
  int sx = col * uKb;
  vec4 acc0 = vec4(0.0);
  vec4 acc1 = vec4(0.0);
  vec4 acc2 = vec4(0.0);
  vec4 acc3 = vec4(0.0);
  for (int kb = kb0; kb < kb1; kb++) {
${e.join(`
`)}
  }
  o0 = packH2(acc0, acc1);
  o1 = packH2(acc2, acc3);
}`}function Av(t){return Ju(t.h2,`${j}
uniform sampler2D uW;
uniform sampler2D uS;
${t.zeros?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uKq;
uniform int uHd;
uniform int uN;
uniform int uRow0;
uniform int uKq0;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int c = x / uKq;
  int kq = x - c * uKq + uKq0;
  int row = c * uHd + y;
  if (row >= uN) { o = vec4(0.0); return; }
  row += uRow0;
  int g = row / 4;
  int r = row - g * 4;
  int col = g / uH;
  int gr = g - col * uH;
  int kb = kq / 8;
  int j = kq - kb * 8;
  vec4 w = texelFetch(uW, ivec2(col * uRowTexels + kb * 32 + r * 8 + j, gr), 0).wzyx;
  float d = comp(texelFetch(uS, ivec2(col * uKb + kb, gr), 0), r);
  float z = ${t.zeros?"float(comp(texelFetch(uZ, ivec2(col * uKb + kb, gr), 0), r))":"8.0"};
  o = (15.0 * w - z) * d;
}`)}function Ev(t){return t.eight?Ju(t.h2,`${j}
uniform isampler2D uW;
uniform sampler2D uS;
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uKq;
uniform int uHd;
uniform int uN;
uniform int uRow0;
uniform int uKq0;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int c = x / uKq;
  int kq = x - c * uKq + uKq0;
  int row = c * uHd + y;
  if (row >= uN) { o = vec4(0.0); return; }
  row += uRow0;
  int g = row / 4;
  int r = row - g * 4;
  int col = g / uH;
  int gr = g - col * uH;
  int kb = kq / 8;
  int j = kq - kb * 8;
  float d = comp(texelFetch(uS, ivec2(col * uKb + kb, gr), 0), r);
  o = vec4(texelFetch(uW, ivec2(col * uRowTexels + kb * 32 + r * 8 + j, gr), 0)) * d;
}`):Ju(t.h2,`${j}
uniform ${t.unorm?"sampler2D":"usampler2D"} uW;
uniform ${t.packed?"usampler2D":"sampler2D"} uS;
${t.zeros&&!t.packed?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uKq;
uniform int uHd;
uniform int uN;
uniform int uRow0;
uniform int uKq0;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int c = x / uKq;
  int kq = x - c * uKq + uKq0;
  int row = c * uHd + y;
  if (row >= uN) { o = vec4(0.0); return; }
  row += uRow0;
  int g = row / 4;
  int r = row - g * 4;
  int col = g / uH;
  int gr = g - col * uH;
  int kb = kq / 8;
  int j = kq - kb * 8;
  int w = j & 3;
  ${t.words?`uint word = comp(texelFetch(uW, ivec2(col * uRowTexels + kb * 4 + r, gr), 0), w);
  uvec4 b = (uvec4(word) >> uvec4(0u, 8u, 16u, 24u)) & 255u;`:t.unorm?"uvec4 b = uvec4(texelFetch(uW, ivec2(col * uRowTexels + kb * 16 + r * 4 + w, gr), 0) * 255.0 + 0.5);":"uvec4 b = texelFetch(uW, ivec2(col * uRowTexels + kb * 16 + r * 4 + w, gr), 0);"}
  vec4 q = vec4(j < 4 ? b & 15u : b >> 4u);
  ${t.packed?`uvec4 sz = texelFetch(uS, ivec2(col * uKb + kb, gr), 0);
  float d = comp(h2lo(sz), r);
  float z = comp(h2hi(sz), r);`:`float d = comp(texelFetch(uS, ivec2(col * uKb + kb, gr), 0), r);
  float z = ${t.zeros?"float(comp(texelFetch(uZ, ivec2(col * uKb + kb, gr), 0), r))":"8.0"};`}
  o = (q - z) * d;
}`)}function Ju(t,e){if(!t)return e;let n=`out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);`,i="if (row >= uN) { o = vec4(0.0); return; }",s=/\n {2}o = ([^;]*);\n}$/;if(!e.includes(n)||!e.includes(i)||!s.test(e))throw new Error("dequantOut: unexpected kernel");return e.replace(n,"vec4 deq(int x, int y) {").replace(i,"if (row >= uN) return vec4(0.0);").replace(s,`
  return $1;
}`)+`
out uvec4 o;
void main() {
  int hk = uKq >> 1;
  int x2 = int(gl_FragCoord.x);
  int c = x2 / hk;
  int x = c * uKq + 2 * (x2 - c * hk);
  int y = int(gl_FragCoord.y);
  o = packH2(deq(x, y), deq(x + 1, y));
}`}var Zu=`${j}
uniform usampler2D uA;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  uvec4 u = texelFetch(uA, ivec2(x / 2, int(gl_FragCoord.y)), 0);
  o = (x & 1) == 1 ? h2hi(u) : h2lo(u);
}`;function Tv(t){let e=t.half?"mediump ":"";return t.packed?Mv(t.half,t.packed):`${j}
uniform ${e}sampler2D uW;
uniform ${e}sampler2D uA;
uniform int uKq;
uniform int uHd;
uniform int uSliceRows;
uniform int uKqSlice;
uniform int uRow0;
uniform int uKq0;
uniform int uKqW;
layout(location = 0) out uvec4 o0;
layout(location = 1) out uvec4 o1;
void main() {
  int g = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int slice = y / uSliceRows;
  int m0 = 4 * (y - slice * uSliceRows);
  int row = 4 * g - uRow0;
  int c = row / uHd;
  int wx = c * uKqW - uKq0;
  int wy = row - c * uHd;
  int kq0 = slice * uKqSlice;
  int kq1 = min(uKq, kq0 + uKqSlice);
  vec4 acc0 = vec4(0.0);
  vec4 acc1 = vec4(0.0);
  vec4 acc2 = vec4(0.0);
  vec4 acc3 = vec4(0.0);
  for (int kq = kq0; kq < kq1; kq++) {
    ${e}vec4 w0 = texelFetch(uW, ivec2(wx + kq, wy), 0);
    ${e}vec4 w1 = texelFetch(uW, ivec2(wx + kq, wy + 1), 0);
    ${e}vec4 w2 = texelFetch(uW, ivec2(wx + kq, wy + 2), 0);
    ${e}vec4 w3 = texelFetch(uW, ivec2(wx + kq, wy + 3), 0);
    ${e}vec4 a;
    a = texelFetch(uA, ivec2(kq, m0), 0);
    acc0 += vec4(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a));
    a = texelFetch(uA, ivec2(kq, m0 + 1), 0);
    acc1 += vec4(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a));
    a = texelFetch(uA, ivec2(kq, m0 + 2), 0);
    acc2 += vec4(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a));
    a = texelFetch(uA, ivec2(kq, m0 + 3), 0);
    acc3 += vec4(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a));
  }
  o0 = packH2(acc0, acc1);
  o1 = packH2(acc2, acc3);
}`}function Mv(t,e){let n=t?"mediump ":"",i=(e&1)!==0,s=(e&2)!==0,r=[],o=a=>r.push(`    ${a}`);for(let a of[0,1,2,3])s&&o(`uvec4 W${a} = texelFetch(uW, ivec2((wx + kq) >> 1, wy + ${a}), 0);`);for(let a of[0,1,2,3])i&&o(`uvec4 A${a} = texelFetch(uA, ivec2(kq >> 1, m0 + ${a}), 0);`);for(let a of[0,1]){let u=a?"h2hi":"h2lo";o("{");for(let c of[0,1,2,3])o(s?`  ${n}vec4 w${c} = ${u}(W${c});`:`  ${n}vec4 w${c} = texelFetch(uW, ivec2(wx + kq + ${a}, wy + ${c}), 0);`);for(let c of[0,1,2,3])o(i?`  { ${n}vec4 a = ${u}(A${c});`:`  { ${n}vec4 a = texelFetch(uA, ivec2(kq + ${a}, m0 + ${c}), 0);`),o(`    acc${c} += vec4(dot(w0, a), dot(w1, a), dot(w2, a), dot(w3, a)); }`);o("}")}return`${j}
uniform ${s?"usampler2D":`${n}sampler2D`} uW;
uniform ${i?"usampler2D":`${n}sampler2D`} uA;
uniform int uKq;
uniform int uHd;
uniform int uSliceRows;
uniform int uKqSlice;
uniform int uRow0;
uniform int uKq0;
uniform int uKqW;
layout(location = 0) out uvec4 o0;
layout(location = 1) out uvec4 o1;
void main() {
  int g = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int slice = y / uSliceRows;
  int m0 = 4 * (y - slice * uSliceRows);
  int row = 4 * g - uRow0;
  int c = row / uHd;
  int wx = c * uKqW - uKq0;
  int wy = row - c * uHd;
  // (Slices are whole blocks, 8 K texels each, and wx a multiple of uKq:
  // every step starts on an even texel.)
  int kq0 = slice * uKqSlice;
  int kq1 = min(uKq, kq0 + uKqSlice);
  vec4 acc0 = vec4(0.0);
  vec4 acc1 = vec4(0.0);
  vec4 acc2 = vec4(0.0);
  vec4 acc3 = vec4(0.0);
  for (int kq = kq0; kq < kq1; kq += 2) {
${r.join(`
`)}
  }
  o0 = packH2(acc0, acc1);
  o1 = packH2(acc2, acc3);
}`}function Fv(t){let e=[],n=s=>e.push(`    ${s}`);if(t.packed?(n("uvec4 sz = texelFetch(uS, ivec2(sx + kb, gr), 0);"),n("vec4 d = h2lo(sz);"),n("vec4 z = h2hi(sz);")):(n("vec4 d = texelFetch(uS, ivec2(sx + kb, gr), 0);"),n(t.zeros?"vec4 z = vec4(texelFetch(uZ, ivec2(sx + kb, gr), 0));":"const vec4 z = vec4(8.0);")),!t.stream||!t.bytes){if(t.normed==="weights")for(let s=0;s<8;s++)n(`vec4 A${s} = texelFetch(uA, ivec2(kb * 8 + ${s}, m), 0) * texelFetch(uNorm, ivec2(kb * 8 + ${s}, 0), 0);`);else if(t.normed==="prescaled")for(let s of[0,1,2,3])n(`uvec4 a${s} = texelFetch(uA, ivec2(uAOff + kb * 4 + ${s}, m), 0);`),n(`vec4 A${2*s} = h2lo(a${s}); vec4 A${2*s+1} = h2hi(a${s});`);else for(let s of[0,1,2,3])n(`uvec4 a${s} = texelFetch(uA, ivec2(kb * 4 + ${s}, m), 0);`),n(`vec4 A${2*s} = h2lo(a${s}); vec4 A${2*s+1} = h2hi(a${s});`);n("float sa = dot(A0 + A1 + A2 + A3 + A4 + A5 + A6 + A7, vec4(1.0));")}else n("float sa = 0.0;");if(n("vec4 b = vec4(0.0);"),t.bytes){n("vec4 bb = vec4(0.0);");for(let s of[0,1,2,3]){if(n("{"),t.stream){for(let r of[s,s+4])t.normed==="weights"?n(`  vec4 A${r} = texelFetch(uA, ivec2(kb * 8 + ${r}, m), 0) * texelFetch(uNorm, ivec2(kb * 8 + ${r}, 0), 0);`):n(`  vec4 A${r} = ${r&1?"h2hi":"h2lo"}(texelFetch(uA, ivec2(${t.normed==="prescaled"?"uAOff + ":""}kb * 4 + ${r>>1}, m), 0));`);n(`  sa += dot(A${s} + A${s+4}, vec4(1.0));`)}n(`  vec4 C = A${s+4} - 16.0 * A${s};`);for(let r of[0,1,2,3]){let o=`texelFetch(uW, ivec2(wx + kb * 16 + ${r*4+s}, gr), 0)`;n(t.unorm?`  { vec4 B = ${o};`:`  { vec4 B = vec4(${o});`),n(`    bb.${"xyzw"[r]} += dot(B, A${s});`),n(`    b.${"xyzw"[r]} += dot(floor(${t.unorm?"B * 15.9375 + 0.03125":"B * 0.0625"}), C); }`)}n("}")}n(t.unorm?"b += 255.0 * bb;":"b += bb;"),n("acc += d * (b - z * sa);")}else{for(let s of[0,1,2,3]){let r=Array.from({length:8},(o,a)=>`dot(texelFetch(uW, ivec2(wx + kb * 32 + ${s*8+a}, gr), 0).wzyx, A${a})`);n(`b.${"xyzw"[s]} = ${r.join(" + ")};`)}n("acc += d * (15.0 * b - z * sa);")}let i=t.normed==="weights"?`${ln}
uniform sampler2D uA;
uniform sampler2D uNorm;`:t.normed==="prescaled"?`${ln}
uniform usampler2D uA;
uniform int uAOff;`:"uniform usampler2D uA;";return`${j}${i}
uniform ${t.bytes&&!t.unorm?"usampler2D":"sampler2D"} uW;
uniform ${t.packed?"usampler2D":"sampler2D"} uS;
${t.zeros&&!t.packed?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uSplit;
uniform int uKbSlice;
${t.offset?"uniform int uGx0;":""}
out vec4 o;
void main() {
  int g = int(gl_FragCoord.x)${t.offset?" - uGx0":""};
  int y = int(gl_FragCoord.y);
  int m = y / uSplit;
  int slice = y - m * uSplit;
  int kb0 = slice * uKbSlice;
  int kb1 = min(uKb, kb0 + uKbSlice);
  int col = g / uH;
  int gr = g - col * uH;
  int wx = col * uRowTexels;
  int sx = col * uKb;
  vec4 acc = vec4(0.0);
  for (int kb = kb0; kb < kb1; kb++) {
${e.join(`
`)}
  }
  o = ${t.normed==="prescaled"?"acc * (rmsScale(m) * 32.0)":t.normed?"acc * rmsScale(m)":"acc"};
}`}function Rv(t){let e=[],n=i=>e.push(`    ${i}`);n("vec4 d = texelFetch(uS, ivec2(sx + kb, gr), 0);"),n(t.zeros?"vec4 z = vec4(texelFetch(uZ, ivec2(sx + kb, gr), 0));":"const vec4 z = vec4(8.0);");for(let i of[0,1,2,3])n(t.prescaled?`uvec4 a${i} = texelFetch(uA, ivec2(uAOff + kb * 4 + ${i}, uRowA0 + r), 0);`:`uvec4 a${i} = texelFetch(uA, ivec2(kb * 4 + ${i}, r), 0);`),n(`vec4 A${2*i} = h2lo(a${i}); vec4 A${2*i+1} = h2hi(a${i});`);n("float sa = dot(A0 + A1 + A2 + A3 + A4 + A5 + A6 + A7, vec4(1.0));"),n("vec4 b = vec4(0.0);");for(let i of[0,1,2,3]){let s=Array.from({length:8},(r,o)=>`dot(texelFetch(uW, ivec2(wx + kb * 32 + ${i*8+o}, gr), 0).wzyx, A${o})`);n(`b.${"xyzw"[i]} = ${s.join(" + ")};`)}return n("acc += d * (15.0 * b - z * sa);"),`${j}
uniform usampler2D uA;
uniform sampler2D uW;
uniform sampler2D uS;
${t.zeros?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uG;
uniform int uOutW;
uniform int uSliceRows;
uniform int uKbSlice;
uniform int uRows;
${t.prescaled?`${ln}
uniform int uAOff;
uniform int uRowA0;`:""}
out vec4 o;
void main() {
  // Row (slice \xB7 uRows + r) \xB7 uSliceRows + yl: token r's slice.
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int block = y / uSliceRows;
  int slice = block / uRows;
  int r = block - slice * uRows;
  int g = (y - block * uSliceRows) * uOutW + x;
  vec4 acc = vec4(0.0);
  if (g < uG) {
    int kb0 = slice * uKbSlice;
    int kb1 = min(uKb, kb0 + uKbSlice);
    int col = g / uH;
    int gr = g - col * uH;
    int wx = col * uRowTexels;
    int sx = col * uKb;
    for (int kb = kb0; kb < kb1; kb++) {
${e.join(`
`)}
    }
  }
  o = ${t.prescaled?"acc * (rmsScale(uRowA0 + r) * 32.0)":"acc"};
}`}function Cv(t){let e=t.zeros?"float(comp(texelFetch(uZ, ivec2(col * uKb + kb, gr), 0), r))":"8.0",n=t.part==="values"?`o = embedTexel(x, y);
  o2 = uvec4(0u);`:t.part==="rms"?`int p = x - uBase;
  int i0 = p * uChunk;
  int i1 = min(uTexels, i0 + uChunk);
  vec4 s = vec4(0.0);
  for (int i = i0; i < i1; i++) {
    vec4 v = embedTexel(i, y);
    s += v * v;
  }
  o = s;
  o2 = uvec4(0u);`:`int j = x - uBase;
  vec4 a = embedTexel(2 * j, y) * texelFetch(uNext, ivec2(2 * j, 0), 0);
  vec4 b = embedTexel(2 * j + 1, y) * texelFetch(uNext, ivec2(2 * j + 1, 0), 0);
  o = vec4(0.0);
  o2 = packH2(a * (1.0 / 32.0), b * (1.0 / 32.0));`;return`${j}
uniform usampler2D uIds;
uniform sampler2D uW;
uniform sampler2D uS;
${t.zeros?"uniform usampler2D uZ;":""}
uniform sampler2D uNext;
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uBase;
uniform int uChunk;
uniform int uTexels;
layout(location = 0) out vec4 o;
layout(location = 1) out uvec4 o2;
vec4 embedTexel(int x, int y) {
  int id = int(texelFetch(uIds, ivec2(0, y), 0).x);
  int g = id >> 2;
  int r = id & 3;
  int col = g / uH;
  int gr = g - col * uH;
  int c = x * 4;
  int kb = c >> 5;
  int j = c & 31;
  float d = comp(texelFetch(uS, ivec2(col * uKb + kb, gr), 0), r);
  vec4 q = floor(15.0 * texelFetch(uW, ivec2(col * uRowTexels + kb * 32 + r * 8 + (j >> 2), gr), 0).wzyx + 0.5);
  return d * (q - ${e});
}
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  ${n}
}`}var ec=`${j}
uniform sampler2D uP;
uniform int uSplit;
uniform int uSliceRows;
uniform int uRows;
out vec4 o;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  vec4 acc = vec4(0.0);
  for (int s = 0; s < uSplit; s++)
    acc += texelFetch(uP, ivec2(p.x, p.y + s * uRows * uSliceRows), 0);
  o = acc;
}`,Jr=`${j}
uniform sampler2D uP;
uniform int uHalf;
out uvec4 o;
vec4 silu(vec4 g) { return g / (1.0 + exp(-g)); }
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 a = silu(pf(uP, 2 * x, m)) * pf(uP, uHalf + 2 * x, m);
  vec4 b = silu(pf(uP, 2 * x + 1, m)) * pf(uP, uHalf + 2 * x + 1, m);
  o = packH2(a, b);
}`,Zr=`${j}
uniform usampler2D uX;
out vec4 o;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  o = pf(uX, p.x, p.y);
}`;function Pv(t){let e=t.zeros?"float(comp(texelFetch(uZ, ivec2(col * uKb + kb, gr), 0), r))":"8.0",n;return t.rgba4?n=`vec4 q = floor(15.0 * texelFetch(uW, ivec2(col * uRowTexels + kb * 32 + r * 8 + (j >> 2), gr), 0).wzyx + 0.5);
  o = d * (q - ${e});`:t.bits===4&&t.bytes?n=`int word = j < 16 ? j >> 2 : (j - 16) >> 2;
  vec4 B = vec4(texelFetch(uW, ivec2(col * uRowTexels + kb * 16 + r * 4 + word, gr), 0));
  vec4 hi = floor(B * 0.0625);
  vec4 q = j < 16 ? B - 16.0 * hi : hi;
  o = d * (q - ${e});`:t.bits===4?n=`uvec4 t = texelFetch(uW, ivec2(col * uRowTexels + kb * 4 + r, gr), 0);
  uint word = comp(t, j < 16 ? j >> 2 : (j - 16) >> 2);
  uvec4 shifts = j < 16 ? uvec4(0u, 8u, 16u, 24u) : uvec4(4u, 12u, 20u, 28u);
  vec4 q = vec4((uvec4(word) >> shifts) & 15u);
  o = d * (q - ${e});`:t.bytes?n="o = d * vec4(texelFetch(uW, ivec2(col * uRowTexels + kb * 32 + r * 8 + (j >> 2), gr), 0));":n=`uvec4 t = texelFetch(uW, ivec2(col * uRowTexels + kb * 8 + r * 2 + (j >> 4), gr), 0);
  uint word = comp(t, (j & 15) >> 2);
  vec4 q = vec4(ivec4(uvec4(word) << uvec4(24u, 16u, 8u, 0u)) >> 24);
  o = d * q;`,`${j}
uniform usampler2D uIds;
uniform ${t.rgba4?"sampler2D":t.bytes&&t.bits===8?"isampler2D":"usampler2D"} uW;
uniform sampler2D uS;
${t.zeros?"uniform usampler2D uZ;":""}
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int id = int(texelFetch(uIds, ivec2(0, y), 0).x);
  int g = id >> 2;
  int r = id & 3;
  int col = g / uH;
  int gr = g - col * uH;
  int c = x * 4;
  int kb = c >> 5;
  int j = c & 31;
  float d = comp(texelFetch(uS, ivec2(col * uKb + kb, gr), 0), r);
  ${n}
}`}var tt=1024,st=64;function qv(t){return`${j}
uniform ${t==="pair"?"usampler2D":"sampler2D"} uX;
uniform int uTexels;
uniform int uChunk;
out vec4 o;
void main() {
  int p = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int i0 = p * uChunk;
  int i1 = min(uTexels, i0 + uChunk);
  vec4 s = vec4(0.0);
  // Unrolled 4 at a time, so the reads go out together.
  for (int i = i0; i < i1; i += 4) {
    for (int k = 0; k < 4; k++) {
      if (i + k >= i1) break;
      vec4 v = ${t!=="f32"?"pf(uX, i + k, m)":"texelFetch(uX, ivec2(i + k, m), 0)"};
      s += v * v;
    }
  }
  o = s;
}`}var ln=`
uniform sampler2D uR;
uniform int uROff;
uniform int uTexels;
uniform int uParts;
uniform float uEps;
float rmsScale(int m) {
  // A constant bound (RMS_PARTS), so the loop unrolls and the reads go out
  // together.
  vec4 s = vec4(0.0);
  for (int p = 0; p < 64/* RMS_REDUCTION */; p++)
    s += texelFetch(uR, ivec2(uROff + p, m), 0);
  return inversesqrt(dot(s, vec4(1.0)) / float(uTexels * 4) + uEps);
}
`,_p=new Map;function hn(t,e){let n=_p.get(t);n||(n=new Map,_p.set(t,n));let i=n.get(e);return i===void 0&&(i=t.replace("64/* RMS_REDUCTION */",String(e)),n.set(e,i)),i}var tc=`${j}${ln}
uniform sampler2D uX;
uniform sampler2D uNorm;
uniform int uRowIn;
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int m = y + max(uRowIn, 0);
  float r = rmsScale(m);
  vec4 a = texelFetch(uX, ivec2(2 * x, m), 0) * r * texelFetch(uNorm, ivec2(2 * x, 0), 0);
  vec4 b = texelFetch(uX, ivec2(2 * x + 1, m), 0) * r * texelFetch(uNorm, ivec2(2 * x + 1, 0), 0);
  o = packH2(a, b);
}`,nc=`${j}${ln}
uniform sampler2D uX;
uniform sampler2D uNorm;
uniform int uRowIn;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y) + max(uRowIn, 0);
  o = clamp(texelFetch(uX, ivec2(x, m), 0) * rmsScale(m) * texelFetch(uNorm, ivec2(x, 0), 0), -65504.0, 65504.0);
}`,ic=`${j}
uniform usampler2D uGU;
uniform int uHalf;
out vec4 o;
vec4 silu(vec4 x) { return x / (1.0 + exp(-x)); }
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  o = clamp(silu(pf(uGU, p.x, p.y)) * pf(uGU, uHalf + p.x, p.y), -65504.0, 65504.0);
}`;function sc(t){return t?`${ln}
uniform sampler2D uNorm;
float rowScale(int m) { return rmsScale(m); }
vec4 added(int x, int m, float rs) {
  return pf(uY, x, m) * rs * texelFetch(uNorm, ivec2(x, 0), 0);
}`:`
uniform int uTexels;
float rowScale(int m) { return 1.0; }
vec4 added(int x, int m, float rs) { return pf(uY, x, m); }`}function rc(t){return t?`layout(location = 0) out vec4 o;
layout(location = 1) out uvec4 o2;`:"out vec4 o;"}function Nv(t,e=!1){return`${j}
uniform sampler2D uH;
uniform usampler2D uY;
${sc(t)}
${rc(e)}
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  o = texelFetch(uH, p, 0) + added(p.x, p.y, rowScale(p.y));
  ${e?"o2 = uvec4(0u);":""}
}`}function Ov(t){return`${j}
uniform sampler2D uH;
uniform usampler2D uY;
uniform sampler2D uNext;
uniform int uBase;
${sc(t)}
${rc(!0)}
void main() {
  int j = int(gl_FragCoord.x) - uBase;
  int m = int(gl_FragCoord.y);
  float rs = rowScale(m);
  vec4 a = (texelFetch(uH, ivec2(2 * j, m), 0) + added(2 * j, m, rs)) * texelFetch(uNext, ivec2(2 * j, 0), 0);
  vec4 b = (texelFetch(uH, ivec2(2 * j + 1, m), 0) + added(2 * j + 1, m, rs)) * texelFetch(uNext, ivec2(2 * j + 1, 0), 0);
  o = vec4(0.0);
  // Scaled down by PRESCALE (the matmul scales back up), so a large
  // residual stays inside half precision's range.
  o2 = packH2(a * (1.0 / 32.0), b * (1.0 / 32.0));
}`}function Bv(t,e=!1){return`${j}
uniform sampler2D uH;
uniform usampler2D uY;
${sc(t)}
uniform int uChunk;
uniform int uBase;
${rc(e)}
void main() {
  int p = int(gl_FragCoord.x) - uBase;
  int m = int(gl_FragCoord.y);
  int i0 = p * uChunk;
  int i1 = min(uTexels, i0 + uChunk);
  float rs = rowScale(m);
  vec4 s = vec4(0.0);
  for (int i = i0; i < i1; i++) {
    vec4 v = texelFetch(uH, ivec2(i, m), 0) + added(i, m, rs);
    s += v * v;
  }
  o = s;
  ${e?"o2 = uvec4(0u);":""}
}`}function Dv(t,e){let n=t;for(let i of e)n=n.replace(`uniform usampler2D ${i};`,`uniform sampler2D ${i};`);return n}function Iv(t){let e=Array.from({length:t},(n,i)=>i).map(n=>`  {
    int t = m - ${t-1-n};
    vec4 y0;
    vec4 y1;
    if (t >= 0) {
      y0 = pf(uBCx, c0, t) * pf(uBCx, 2 * dt + c0, t);
      y1 = pf(uBCx, c0 + 1, t) * pf(uBCx, 2 * dt + c0 + 1, t);
    } else {
      y0 = texelFetch(uState, ivec2(c0, ${t-1} + t), 0);
      y1 = texelFetch(uState, ivec2(c0 + 1, ${t-1} + t), 0);
    }
    a0 += texelFetch(uConv, ivec2(c0, ${n}), 0) * y0;
    a1 += texelFetch(uConv, ivec2(c0 + 1, ${n}), 0) * y1;
  }`).join(`
`);return`${j}
uniform usampler2D uBCx;
uniform sampler2D uState;
uniform sampler2D uConv;
uniform int uDt;
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int dt = uDt;
  int c0 = 2 * x;
  vec4 a0 = vec4(0.0);
  vec4 a1 = vec4(0.0);
${e}
  vec4 C0 = pf(uBCx, dt + c0, m);
  vec4 C1 = pf(uBCx, dt + c0 + 1, m);
  o = packH2(C0 * a0, C1 * a1);
}`}function Lv(t){return`${j}
uniform usampler2D uBCx;
uniform sampler2D uState;
uniform int uDt;
uniform int uM;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int i = int(gl_FragCoord.y);
  int t = uM - ${t-1} + i;
  if (t >= 0) {
    o = pf(uBCx, x, t) * pf(uBCx, 2 * uDt + x, t);
  } else {
    o = texelFetch(uState, ivec2(x, uM + i), 0);
  }
}`}function zv(t){let e=t-1,n=Array.from({length:t},(i,s)=>s).map(i=>`    {
      int t = m - ${e-i};
      vec4 y0;
      vec4 y1;
      if (t >= 0) {
        y0 = pf(uBCx, c0, t) * pf(uBCx, 2 * dt + c0, t);
        y1 = pf(uBCx, c0 + 1, t) * pf(uBCx, 2 * dt + c0 + 1, t);
      } else {
        y0 = texelFetch(uState, ivec2(c0, ${e} + t), 0);
        y1 = texelFetch(uState, ivec2(c0 + 1, ${e} + t), 0);
      }
      a0 += texelFetch(uConv, ivec2(c0, ${i}), 0) * y0;
      a1 += texelFetch(uConv, ivec2(c0 + 1, ${i}), 0) * y1;
    }`).join(`
`);return`${j}
uniform usampler2D uBCx;
uniform sampler2D uState;
uniform sampler2D uConv;
uniform int uDt;
uniform int uM;
layout(location = 0) out uvec4 o0;
layout(location = 1) out vec4 o1;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int dt = uDt;
  o0 = uvec4(0u);
  o1 = vec4(0.0);
  if (m < ${e}) {
    int t = uM - ${e} + m;
    o1 = t >= 0
      ? pf(uBCx, x, t) * pf(uBCx, 2 * dt + x, t)
      : texelFetch(uState, ivec2(x, uM + m), 0);
  }
  if (2 * x < dt && m < uM) {
    int c0 = 2 * x;
    vec4 a0 = vec4(0.0);
    vec4 a1 = vec4(0.0);
${n}
    vec4 C0 = pf(uBCx, dt + c0, m);
    vec4 C1 = pf(uBCx, dt + c0 + 1, m);
    o0 = packH2(C0 * a0, C1 * a1);
  }
}`}function Kv(t){let e=t-1;return`${j}
uniform usampler2D uBCx;
uniform sampler2D uState;
uniform int uDt;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int p = y / ${e} + 1;
  int i = y - (p - 1) * ${e};
  int t = p - ${e} + i;
  if (t >= 0) {
    o = pf(uBCx, x, t) * pf(uBCx, 2 * uDt + x, t);
  } else {
    o = texelFetch(uState, ivec2(x, p + i), 0);
  }
}`}function Gv(t,e=!1){return`${j}
uniform usampler2D uBA;
uniform sampler2D uA;
uniform sampler2D uDt;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  if (x < ${t}) {
    o = 1.0 / (1.0 + exp(-pf(uBA, x, m)));
  } else {
    int i = x - ${t};
    vec4 t = pf(uBA, x, m) + texelFetch(uDt, ivec2(i, 0), 0);
    vec4 softplus = max(t, 0.0) + log(1.0 + exp(-abs(t)));
    o = ${e?"":"exp"}(texelFetch(uA, ivec2(i, 0), 0) * softplus);
  }
}`}function Cp(t){let e=t-1;return Array.from({length:t},(n,i)=>i).map(n=>`  {
    int t = m - ${e-n};
    vec4 y;
    if (t >= 0) y = pf(uIn, x, t);
    else y = texelFetch(uState, ivec2(x, ${e} + t), 0);
    acc += texelFetch(uConv, ivec2(x, ${n}), 0) * y;
  }`).join(`
`)}function jv(t){return`${j}
uniform usampler2D uIn;
uniform sampler2D uState;
uniform sampler2D uConv;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 acc = vec4(0.0);
${Cp(t)}
  o = acc / (1.0 + exp(-acc));
}`}function Uv(t){return`${j}
uniform usampler2D uIn;
uniform sampler2D uState;
uniform sampler2D uConv;
uniform int uM;
layout(location = 0) out vec4 o;
layout(location = 1) out vec4 oState;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 acc = vec4(0.0);
${Cp(t)}
  o = acc / (1.0 + exp(-acc));
  int ts = uM - ${t-1} + m;
  if (ts >= 0) oState = pf(uIn, x, ts);
  else oState = texelFetch(uState, ivec2(x, uM + m), 0);
}`}function Wv(t){return`${j}
uniform usampler2D uIn;
uniform sampler2D uState;
uniform int uM;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int i = int(gl_FragCoord.y);
  int t = uM - ${t-1} + i;
  if (t >= 0) o = pf(uIn, x, t);
  else o = texelFetch(uState, ivec2(x, uM + i), 0);
}`}function Hv(t,e=!1){let n=t/4;return`${j}
uniform sampler2D uQKV;
uniform int uK4;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int base = (x / ${n}) * ${n};
  vec4 s = vec4(0.0);
  for (int i = 0; i < ${n}; i++) {
    vec4 v = texelFetch(uQKV, ivec2(base + i, m), 0);
    s += v * v;
  }
  float inv = ${e?"1.0 / max(sqrt(dot(s, vec4(1.0))), 1e-6)":"inversesqrt(dot(s, vec4(1.0)) + 1e-6)"};
  o = texelFetch(uQKV, ivec2(x, m), 0) * inv * (x < uK4 ? ${(1/Math.sqrt(t)).toFixed(9)} : 1.0);
}`}function Qv(t){let e=t.keyHeadDim/4,n=t.valueHeadDim/4,i=t.out==="both"?`layout(location = 0) out vec4 oDelta;
layout(location = 1) out vec4 oOut;`:"out vec4 oResult;",s=t.out==="both"?`oDelta = d;
  oOut = decay * qs + qk * d;`:t.out==="delta"?"oResult = d;":"oResult = decay * qs + qk * d;";return`${j}
uniform sampler2D uS;
uniform sampler2D uQK;
uniform sampler2D uQKV;
uniform sampler2D uG;
uniform int uK4;
uniform int uH4;
${i}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${n};
  int kb = h * ${e};
  vec4 kv = vec4(0.0);
  vec4 qs = vec4(0.0);
  float qk = 0.0;
  for (int i = 0; i < ${e}; i++) {
    vec4 q = texelFetch(uQK, ivec2(kb + i, m), 0);
    vec4 k = texelFetch(uQK, ivec2(uK4 + kb + i, m), 0);
    qk += dot(q, k);
    int r = 4 * i;
    vec4 s0 = texelFetch(uS, ivec2(x, r), 0);
    vec4 s1 = texelFetch(uS, ivec2(x, r + 1), 0);
    vec4 s2 = texelFetch(uS, ivec2(x, r + 2), 0);
    vec4 s3 = texelFetch(uS, ivec2(x, r + 3), 0);
    kv += s0 * k.x + s1 * k.y + s2 * k.z + s3 * k.w;
    qs += s0 * q.x + s1 * q.y + s2 * q.z + s3 * q.w;
  }
  float beta = comp(texelFetch(uG, ivec2(h >> 2, m), 0), h & 3);
  float decay = comp(texelFetch(uG, ivec2(uH4 + (h >> 2), m), 0), h & 3);
  vec4 v = texelFetch(uQKV, ivec2(2 * uK4 + x, m), 0);
  vec4 d = beta * (v - decay * kv);
  ${s}
}`}function Vv(t){let e=t.keyHeadDim/4,n=t.valueHeadDim/4;if(e!==n)throw new Error("The fused recurrence needs as many key dims as value dims.");let i=(1/Math.sqrt(t.keyHeadDim)).toFixed(9);return`${j}
uniform sampler2D uS;
uniform sampler2D uQKV;
uniform sampler2D uBA;
uniform sampler2D uA;
uniform sampler2D uDt;
uniform int uK4;
uniform int uH4;
uniform int uBAx;
layout(location = 0) out vec4 oDelta;
layout(location = 1) out vec4 oOut;
layout(location = 2) out vec4 oK;
layout(location = 3) out vec4 oDecay;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${n};
  int kb = h * ${e};
  vec4 sq = vec4(0.0);
  vec4 sk = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 v = texelFetch(uQKV, ivec2(kb + i, m), 0);
    sq += v * v;
  }
  for (int i = 0; i < ${e}; i++) {
    vec4 v = texelFetch(uQKV, ivec2(uK4 + kb + i, m), 0);
    sk += v * v;
  }
  float invq = inversesqrt(dot(sq, vec4(1.0)) + 1e-6);
  float invk = inversesqrt(dot(sk, vec4(1.0)) + 1e-6);
  vec4 kv = vec4(0.0);
  vec4 qs = vec4(0.0);
  float qk = 0.0;
  for (int i = 0; i < ${e}; i++) {
    vec4 q = texelFetch(uQKV, ivec2(kb + i, m), 0) * invq * ${i};
    vec4 k = texelFetch(uQKV, ivec2(uK4 + kb + i, m), 0) * invk * 1.0;
    qk += dot(q, k);
    int r = 4 * i;
    vec4 s0 = texelFetch(uS, ivec2(x, r), 0);
    vec4 s1 = texelFetch(uS, ivec2(x, r + 1), 0);
    vec4 s2 = texelFetch(uS, ivec2(x, r + 2), 0);
    vec4 s3 = texelFetch(uS, ivec2(x, r + 3), 0);
    kv += s0 * k.x + s1 * k.y + s2 * k.z + s3 * k.w;
    qs += s0 * q.x + s1 * q.y + s2 * q.z + s3 * q.w;
  }
  int g = h >> 2;
  float beta = comp(1.0 / (1.0 + exp(-pf(uBA, uBAx + g, m))), h & 3);
  vec4 t = pf(uBA, uBAx + uH4 + g, m) + texelFetch(uDt, ivec2(g, 0), 0);
  vec4 softplus = max(t, 0.0) + log(1.0 + exp(-abs(t)));
  float decay = comp(exp(texelFetch(uA, ivec2(g, 0), 0) * softplus), h & 3);
  vec4 v = texelFetch(uQKV, ivec2(2 * uK4 + x, m), 0);
  vec4 d = beta * (v - decay * kv);
  oDelta = d;
  oOut = decay * qs + qk * d;
  oK = texelFetch(uQKV, ivec2(uK4 + x, m), 0) * invk * 1.0;
  oDecay = vec4(decay, 0.0, 0.0, 0.0);
}`}function Xv(t){let e=t.valueHeadDim/4;return`${j}
uniform sampler2D uS;
uniform sampler2D uQK;
uniform sampler2D uDelta;
uniform sampler2D uG;
uniform int uRow;
uniform int uK4;
uniform int uH4;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int k = int(gl_FragCoord.y);
  int h = x / ${e};
  float decay = ${t.texelDecay?"texelFetch(uG, ivec2(x, uRow), 0).x":"comp(texelFetch(uG, ivec2(uH4 + (h >> 2), uRow), 0), h & 3)"};
  int kc = h * ${t.keyHeadDim} + k;
  float kk = comp(texelFetch(uQK, ivec2(uK4 + (kc >> 2), uRow), 0), kc & 3);
  o = decay * texelFetch(uS, ivec2(x, k), 0) + kk * texelFetch(uDelta, ivec2(x, uRow), 0);
}`}function Yv(t){let e=t/4;return`${j}
uniform sampler2D uO;
uniform usampler2D uIn;
uniform sampler2D uNorm;
uniform int uZ;
uniform float uEps;
out uvec4 o;
vec4 gated(int t, int m, int base, float inv) {
  vec4 z = pf(uIn, uZ + t, m);
  return texelFetch(uO, ivec2(t, m), 0) * inv * texelFetch(uNorm, ivec2(t - base, 0), 0) * (z / (1.0 + exp(-z)));
}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int base = ((2 * x) / ${e}) * ${e};
  vec4 s = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 v = texelFetch(uO, ivec2(base + i, m), 0);
    s += v * v;
  }
  float inv = inversesqrt(dot(s, vec4(1.0)) / ${t}.0 + uEps);
  o = packH2(gated(2 * x, m, base, inv), gated(2 * x + 1, m, base, inv));
}`}var fs=t=>`uniform int uFirst;
int chunkStart(int t) { return t < uFirst ? 0 : uFirst + ((t - uFirst) / ${t}) * ${t}; }`;function Jv(t){return`${j}
uniform sampler2D uG;
uniform int uH4;
${fs(t)}
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 s = vec4(0.0);
  for (int r = chunkStart(m); r <= m; r++) s += texelFetch(uG, ivec2(uH4 + x, r), 0);
  o = s;
}`}var eo=`float linG(highp sampler2D cum, int h, int r) {
  return comp(texelFetch(cum, ivec2(h >> 2, r), 0), h & 3);
}`;function Zv(t){let e=t.keyHeadDim/4,n=t.chunk/4,i=t.out==="both"?`layout(location = 0) out vec4 oA;
layout(location = 1) out vec4 oP;`:"out vec4 oResult;",s=t.out==="both"?`oA = a;
  oP = p;`:t.out==="a"?"oResult = a;":"oResult = p;";return`${j}
uniform sampler2D uQK;
uniform sampler2D uG;
uniform sampler2D uCum;
uniform int uK4;
${fs(t.chunk)}
${i}
${eo}
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int h = x / ${n};
  int s0 = chunkStart(t) + 4 * (x - h * ${n});
  int kb = h * ${e};
  ivec4 s = ivec4(s0, s0 + 1, s0 + 2, s0 + 3);
  // (Columns past t are masked out below; their rows are read as t's.)
  ivec4 r = min(s, ivec4(t));
  vec4 kk = vec4(0.0);
  vec4 qk = vec4(0.0);
  if (s0 <= t) {
    for (int i = 0; i < ${e}; i++) {
      vec4 q = texelFetch(uQK, ivec2(kb + i, t), 0);
      vec4 k = texelFetch(uQK, ivec2(uK4 + kb + i, t), 0);
      vec4 k0 = texelFetch(uQK, ivec2(uK4 + kb + i, r.x), 0);
      vec4 k1 = texelFetch(uQK, ivec2(uK4 + kb + i, r.y), 0);
      vec4 k2 = texelFetch(uQK, ivec2(uK4 + kb + i, r.z), 0);
      vec4 k3 = texelFetch(uQK, ivec2(uK4 + kb + i, r.w), 0);
      kk += vec4(dot(k, k0), dot(k, k1), dot(k, k2), dot(k, k3));
      qk += vec4(dot(q, k0), dot(q, k1), dot(q, k2), dot(q, k3));
    }
  }
  float gt = linG(uCum, h, t);
  vec4 gs = vec4(linG(uCum, h, r.x), linG(uCum, h, r.y), linG(uCum, h, r.z), linG(uCum, h, r.w));
  vec4 decay = exp(min(gt - gs, 0.0));
  float beta = comp(texelFetch(uG, ivec2(h >> 2, t), 0), h & 3);
  vec4 a = beta * decay * kk * vec4(lessThan(s, ivec4(t)));
  vec4 p = decay * qk * vec4(lessThanEqual(s, ivec4(t)));
  ${s}
}`}function ey(t){let e=t/4;return`${j}
uniform sampler2D uA;
${fs(t)}
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int h = x / ${e};
  int j4 = x - h * ${e};
  int c0 = chunkStart(t);
  int rt = t - c0;
  int j0 = 4 * j4;
  o = vec4(0.0);
  if (j0 > rt) return;
  vec4 X[${t}];
  for (int i = 0; i < ${t}; i++) X[i] = vec4(0.0);
  ivec4 cols = ivec4(j0, j0 + 1, j0 + 2, j0 + 3);
  for (int r = j0; r <= rt; r++) {
    vec4 acc = vec4(equal(cols, ivec4(r)));
    // (A is 0 from column r on, and X is still 0 there.)
    for (int s4 = j4; 4 * s4 < r; s4++) {
      vec4 a = texelFetch(uA, ivec2(h * ${e} + s4, c0 + r), 0);
      int s = 4 * s4;
      acc -= a.x * X[s] + a.y * X[s + 1] + a.z * X[s + 2] + a.w * X[s + 3];
    }
    X[r] = acc;
  }
  o = X[rt];
}`}function ty(t){let e=t.chunk/4,n=(t.out==="w"?t.keyHeadDim:t.valueHeadDim)/4,i=t.out==="both"?`layout(location = 0) out vec4 oU;
layout(location = 1) out vec4 oW;`:"out vec4 oResult;",s=t.out==="both"?`oU = u;
  oW = w;`:t.out==="u"?"oResult = u;":"oResult = w;",r=t.out!=="w",o=t.out!=="u";return`${j}
uniform sampler2D uT;
uniform sampler2D uQK;
uniform sampler2D uQKV;
uniform sampler2D uG;
uniform sampler2D uCum;
uniform int uK4;
${fs(t.chunk)}
${i}
${eo}
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int h = x / ${n};
  int c0 = chunkStart(t);
  vec4 u = vec4(0.0);
  vec4 w = vec4(0.0);
  for (int s = c0; s <= t; s++) {
    int j = s - c0;
    float tau = comp(texelFetch(uT, ivec2(h * ${e} + (j >> 2), t), 0), j & 3)
      * comp(texelFetch(uG, ivec2(h >> 2, s), 0), h & 3);
    ${r?"u += tau * texelFetch(uQKV, ivec2(2 * uK4 + x, s), 0);":""}
    ${o?"w += tau * exp(linG(uCum, h, s)) * texelFetch(uQK, ivec2(uK4 + x, s), 0);":""}
  }
  ${s}
}`}function ny(t){let e=t.chunk/4,n=(t.out==="q"?t.keyHeadDim:t.valueHeadDim)/4,i=t.out==="both"?`layout(location = 0) out vec4 oI;
layout(location = 1) out vec4 oQ;`:"out vec4 oResult;",s=t.out==="both"?`oI = oi;
  oQ = q;`:t.out==="oi"?"oResult = oi;":"oResult = q;";return`${j}
uniform sampler2D uP;
uniform sampler2D uU;
uniform sampler2D uW;
uniform sampler2D uQK;
uniform sampler2D uCum;
${fs(t.chunk)}
${i}
${eo}
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int h = x / ${n};
  int c0 = chunkStart(t);
  vec4 oi = vec4(0.0);
  vec4 pw = vec4(0.0);
  for (int s = c0; s <= t; s++) {
    int j = s - c0;
    float p = comp(texelFetch(uP, ivec2(h * ${e} + (j >> 2), t), 0), j & 3);
    ${t.out!=="q"?"oi += p * texelFetch(uU, ivec2(x, s), 0);":""}
    ${t.out!=="oi"?"pw += p * texelFetch(uW, ivec2(x, s), 0);":""}
  }
  vec4 q = ${t.out!=="oi"?"exp(linG(uCum, h, t)) * texelFetch(uQK, ivec2(x, t), 0) - pw":"vec4(0.0)"};
  ${s}
}`}function iy(t){let e=t.keyHeadDim/4,n=t.valueHeadDim/4,i=t.out==="both"?`layout(location = 0) out vec4 oDelta;
layout(location = 1) out vec4 oOut;`:"out vec4 oResult;",s=t.out==="both"?`oDelta = texelFetch(uU, ivec2(x, t), 0) - ws;
  oOut = texelFetch(uOi, ivec2(x, t), 0) + qs;`:t.out==="delta"?"oResult = texelFetch(uU, ivec2(x, t), 0) - ws;":"oResult = texelFetch(uOi, ivec2(x, t), 0) + qs;";return`${j}
uniform sampler2D uS;
uniform sampler2D uU;
uniform sampler2D uW;
uniform sampler2D uOi;
uniform sampler2D uQp;
${i}
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int kb = (x / ${n}) * ${e};
  vec4 ws = vec4(0.0);
  vec4 qs = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 w = texelFetch(uW, ivec2(kb + i, t), 0);
    vec4 q = texelFetch(uQp, ivec2(kb + i, t), 0);
    int r = 4 * i;
    vec4 s0 = texelFetch(uS, ivec2(x, r), 0);
    vec4 s1 = texelFetch(uS, ivec2(x, r + 1), 0);
    vec4 s2 = texelFetch(uS, ivec2(x, r + 2), 0);
    vec4 s3 = texelFetch(uS, ivec2(x, r + 3), 0);
    ws += s0 * w.x + s1 * w.y + s2 * w.z + s3 * w.w;
    qs += s0 * q.x + s1 * q.y + s2 * q.z + s3 * q.w;
  }
  ${s}
}`}function sy(t){let e=t.valueHeadDim/4;return`${j}
uniform sampler2D uS;
uniform sampler2D uQK;
uniform sampler2D uDelta;
uniform sampler2D uCum;
uniform int uK4;
uniform int uC0;
uniform int uC1;
out vec4 o;
${eo}
void main() {
  int x = int(gl_FragCoord.x);
  int k = int(gl_FragCoord.y);
  int h = x / ${e};
  int kc = h * ${t.keyHeadDim} + k;
  float last = linG(uCum, h, uC1 - 1);
  vec4 acc = exp(last) * texelFetch(uS, ivec2(x, k), 0);
  for (int s = uC0; s < uC1; s++) {
    float kk = comp(texelFetch(uQK, ivec2(uK4 + (kc >> 2), s), 0), kc & 3);
    acc += exp(last - linG(uCum, h, s)) * kk * texelFetch(uDelta, ivec2(x, s), 0);
  }
  o = acc;
}`}var Jn=`${j}
uniform sampler2D uX;
uniform int uOff;
out vec4 o;
void main() {
  o = texelFetch(uX, ivec2(int(gl_FragCoord.x), int(gl_FragCoord.y) + uOff), 0);
}`;function ry(t){let e=t.out==="h2"?2:1,n=t.headDim/4,i=`${t.mrope?`
uniform sampler2D uPositions;
ivec4 mpos;
/* cos and sin of position pos times frequencies 4f..4f + 3 (pos = lo + ${tt} \xB7 hi). */
void angles(int pos, int f, out vec4 cs, out vec4 sn) {
  int lo = pos & ${tt-1};
  int hi = ${tt} + (pos >> ${Math.log2(tt)});
  vec4 c1 = texelFetch(uRope, ivec2(f, lo), 0);
  vec4 s1 = texelFetch(uRope, ivec2(${n/2} + f, lo), 0);
  vec4 c2 = texelFetch(uRope, ivec2(f, hi), 0);
  vec4 s2 = texelFetch(uRope, ivec2(${n/2} + f, hi), 0);
  cs = c1 * c2 - s1 * s2;
  sn = s1 * c2 + c1 * s2;
}`:""}
vec4 rotated(int base, int t, int pos, float inv) {
  vec4 v = pf(uQKVG, base + t, m)${t.norm?" * inv * texelFetch(uNorm, ivec2(t, 0), 0)":""};
  ${t.rope?`if (t >= 2 * uPairTexels) return v;
  bool first = t < uPairTexels;
  int tp = first ? t + uPairTexels : t - uPairTexels;
  int f = first ? t : tp;
  vec4 p = pf(uQKVG, base + tp, m)${t.norm?" * inv * texelFetch(uNorm, ivec2(tp, 0), 0)":""};
${t.mrope?`  vec4 cs, sn, ch, sh, cw, sw;
  angles(mpos.x, f, cs, sn);
  angles(mpos.y, f, ch, sh);
  angles(mpos.z, f, cw, sw);
  // Frequency 4f + i takes the position (4f + i) mod 3: t, h or w.
  ivec4 k = (ivec4(4 * f) + ivec4(0, 1, 2, 3)) % 3;
  vec4 isH = vec4(equal(k, ivec4(1)));
  vec4 isW = vec4(equal(k, ivec4(2)));
  cs = mix(mix(cs, ch, isH), cw, isW);
  sn = mix(mix(sn, sh, isH), sw, isW);`:`  // pos = lo + ${tt} \xB7 hi: cos and sin of each part's angle, added.
  int lo = pos & ${tt-1};
  int hi = ${tt} + (pos >> ${Math.log2(tt)});
  vec4 c1 = texelFetch(uRope, ivec2(f, lo), 0);
  vec4 s1 = texelFetch(uRope, ivec2(${n/2} + f, lo), 0);
  vec4 c2 = texelFetch(uRope, ivec2(f, hi), 0);
  vec4 s2 = texelFetch(uRope, ivec2(${n/2} + f, hi), 0);
  vec4 cs = c1 * c2 - s1 * s2;
  vec4 sn = s1 * c2 + c1 * s2;`}
  return first ? v * cs - p * sn : v * cs + p * sn;`:"return v;"}
}`,s=t.cache;if(t.out==="cache"&&!s)throw new Error("Queries in the cache need its shape.");let r=t.out==="cache"&&s?`int slot = int(gl_FragCoord.y) - uRowOffset;
  m = slot / ${s.slots};
  int x = (slot - m * ${s.slots}) * ${s.kvWidth} + int(gl_FragCoord.x) - uXOff;
  if (x >= ${s.texels}) { o = uvec4(0u); return; }`:`int x = int(gl_FragCoord.x) - uXOff;
  m = int(gl_FragCoord.y) - uRowOffset;`;return`${j}
uniform usampler2D uQKVG;
uniform sampler2D uNorm;
uniform sampler2D uRope;
uniform int uBase;
uniform int uPairTexels;
uniform int uPos0;
uniform int uRowOffset;
uniform int uXOff;
uniform float uEps;
uniform float uScale;
int m;
${i}
out ${t.out==="f32"?"vec4":"uvec4"} o;
void main() {
  ${r}
  int head = x / ${n/e};
  int t0 = (x % ${n/e}) * ${e};
  int base = uBase + head * ${n};
  float inv = 1.0;
  ${t.norm?`vec4 s = vec4(0.0);
  for (int i = 0; i < ${n}; i++) {
    vec4 v = pf(uQKVG, base + i, m);
    s += v * v;
  }
  inv = inversesqrt(dot(s, vec4(1.0)) / ${t.headDim}.0 + uEps);`:""}
  int pos = uPos0 + m;${t.mrope?`
  mpos = ivec4(texelFetch(uPositions, ivec2(0, m), 0) + 0.5);`:""}
  ${t.out==="f32"?"o = rotated(base, t0, pos, inv) * uScale;":t.out==="cache"?"o = floatBitsToUint(rotated(base, t0, pos, inv) * uScale);":"o = packH2(rotated(base, t0, pos, inv), rotated(base, t0 + 1, pos, inv));"}
}`}function oc(t){return t==="dim"?`vec4 g0 = pf(uQKVG, uGateTexel + 2 * x, m);
  vec4 g1 = pf(uQKVG, uGateTexel + 2 * x + 1, m);
  o = packH2(lo / (l * (1.0 + exp(-g0))), hi / (l * (1.0 + exp(-g1))));`:`${t?`float gate = comp(pf(uQKVG, uGateTexel + h / 4, m), h & 3);
  float scale = 1.0 / (l * (1.0 + exp(-gate)));`:"float scale = 1.0 / l;"}
  o = packH2(lo * scale, hi * scale);`}var to=`
uniform int uKvShift;
uniform int uKvWidth;
ivec2 kvAt(int x, int slot) {
  return ivec2(x + (slot >> uKvShift) * uKvWidth, slot & ((1 << uKvShift) - 1));
}`,no=t=>Array.from({length:t},(e,n)=>n===0?"uS":`uS${n}`),oy=t=>{if(t===1)return"vec4 S(int h, ivec2 p) { return texelFetch(uS, p, 0); }";let e=no(t),n=`texelFetch(${e[t-1]}, p, 0)`;for(let i=t-2;i>=0;i--)n=`hm == ${i} ? texelFetch(${e[i]}, p, 0) : ${n}`;return`vec4 S(int h, ivec2 p) { int hm = h % ${t}; return ${n}; }`};function ay(t,e,n,i=!1){let s=i?"-65504.0":"-1e30",r=t/8,o=Array.from({length:e},(c,h)=>h),a=c=>n?`ivec2 pq${c};
  {
    int t = (h0 + ${c}) * ${2*r};
    int slot = uQSlot0 + m * ${n.slots} + t / ${n.kvWidth};
    if (uRing > 0) slot -= (slot / uRing) * uRing;
    pq${c} = kvAt(t - (t / ${n.kvWidth}) * ${n.kvWidth}, slot);
  }`:"",u=(c,h)=>n?`uintBitsToFloat(texelFetch(uK, ivec2(pq${c}.x + 2 * u + ${h}, pq${c}.y), 0))`:`texelFetch(uQ, ivec2((h0 + ${c}) * ${2*r} + 2 * u + ${h}, m), 0)`;return`${j}
${n?"uniform int uQSlot0;":"uniform sampler2D uQ;"}
uniform usampler2D uK;
uniform int uRows;
uniform int uM0;
uniform int uRing;
uniform int uJ0;
uniform int uKeys;
uniform int uPos0;
uniform int uWindow;
uniform int uGroup;
uniform int uKt;
uniform int uPanelRows;
uniform int uTotalRows;
uniform int uSegRows;
uniform int uSegKeys;
${to}
${o.map(c=>`layout(location = ${c}) out vec4 o${c};`).join(`
`)}
void main() {
  // Panels of uKt texels side by side, each holding uPanelRows rows: row r
  // (query m of row group g, r = g \xB7 uRows + m \u2212 uM0) at (panel \xB7 uKt + x, y).
  int panel = int(gl_FragCoord.x) / uKt;
  int x = int(gl_FragCoord.x) - panel * uKt;
  int y = panel * uPanelRows + int(gl_FragCoord.y);
  if (y >= uTotalRows) {
    ${o.map(c=>`o${c} = vec4(${s});`).join(" ")}
    return;
  }
  // Key segment s of a long range: its rows follow segment s - 1's.
  int s = y / uSegRows;
  y -= s * uSegRows;
  int g = y / uRows;
  int m = uM0 + (y - g * uRows);
  int h0 = g * ${e};
  int kh = h0 / uGroup;
  int qpos = uPos0 + m;
  // The 4 keys' rows (masked ones read row 0 and are dropped below), and
  // each query texel read once for all 4.
  // (Whole-vector ops: some compilers get component writes in loops wrong.)
  ivec4 j = uJ0 + s * uSegKeys + 4 * x + ivec4(0, 1, 2, 3);
  ivec4 inRange = ivec4(lessThan(j - uJ0, ivec4(uKeys)));
  ivec4 past = ivec4(lessThanEqual(j, ivec4(qpos)));
  ivec4 inWindow = uWindow > 0 ? ivec4(lessThan(qpos - j, ivec4(uWindow))) : ivec4(1);
  ivec4 liveInt = inRange * past * inWindow;
  bvec4 live = bvec4(liveInt);
  ivec4 row = (uRing > 0 ? j - (j / uRing) * uRing : j) * liveInt;
  if (!any(live)) {
    ${o.map(c=>`o${c} = vec4(${s});`).join(" ")}
    return;
  }
${o.map(a).join(`
`)}
  ivec2 p0 = kvAt(kh * ${r}, row.x);
  ivec2 p1 = kvAt(kh * ${r}, row.y);
  ivec2 p2 = kvAt(kh * ${r}, row.z);
  ivec2 p3 = kvAt(kh * ${r}, row.w);
  ${o.map(c=>`vec4 acc${c} = vec4(0.0);`).join(" ")}
  for (int u = 0; u < ${r}; u++) {
    uvec4 k0 = texelFetch(uK, ivec2(p0.x + u, p0.y), 0);
    uvec4 k1 = texelFetch(uK, ivec2(p1.x + u, p1.y), 0);
    uvec4 k2 = texelFetch(uK, ivec2(p2.x + u, p2.y), 0);
    uvec4 k3 = texelFetch(uK, ivec2(p3.x + u, p3.y), 0);
    vec4 l0 = h2lo(k0), u0 = h2hi(k0), l1 = h2lo(k1), u1 = h2hi(k1);
    vec4 l2 = h2lo(k2), u2 = h2hi(k2), l3 = h2lo(k3), u3 = h2hi(k3);
${o.map(c=>`    {
      vec4 qa = ${u(c,0)};
      vec4 qb = ${u(c,1)};
      acc${c} += vec4(dot(qa, l0) + dot(qb, u0), dot(qa, l1) + dot(qb, u1),
        dot(qa, l2) + dot(qb, u2), dot(qa, l3) + dot(qb, u3));
    }`).join(`
`)}
  }
  ${o.map(c=>`o${c} = mix(vec4(${s}), ${i?`clamp(acc${c}, -65000.0, 65000.0)`:`acc${c}`}, live);`).join(`
  `)}
}`}function uy(t,e,n){let i=t/8;return`${j}
${no(n).map(s=>`uniform sampler2D ${s};`).join(`
`)}
uniform usampler2D uV;
uniform usampler2D uQKVG;
uniform int uRows;
uniform int uM0;
uniform int uRing;
uniform int uJ0;
uniform int uKeys;
uniform int uGroup;
uniform int uGateTexel;
uniform int uKt;
uniform int uPanelRows;
uniform int uVOff;
${to}
${oy(n)}
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${i};
  int u = x - h * ${i};
  int kh = h / uGroup;
  int r = (h / ${n}) * uRows + (m - uM0);
  int panel = r / uPanelRows;
  int row = r - panel * uPanelRows;
  int sx = panel * uKt;
  // Whole score texels, two at a time with their own sums, so the reads
  // go out together (masked keys score -1e30: weight 0).
  int texels = (uKeys + 3) / 4;
  vec4 m0 = vec4(-1e30);
  vec4 m1 = vec4(-1e30);
  int i = 0;
  for (; i + 1 < texels; i += 2) {
    m0 = max(m0, S(h, ivec2(sx + i, row)));
    m1 = max(m1, S(h, ivec2(sx + i + 1, row)));
  }
  if (i < texels) m0 = max(m0, S(h, ivec2(sx + i, row)));
  m0 = max(m0, m1);
  float mx = max(max(m0.x, m0.y), max(m0.z, m0.w));
  int vx = uVOff + kh * ${i} + u;
  vec4 l4 = vec4(0.0);
  vec4 lo = vec4(0.0);
  vec4 hi = vec4(0.0);
  vec4 lo1 = vec4(0.0);
  vec4 hi1 = vec4(0.0);
  for (i = 0; i < texels; i += 2) {
    bool two = i + 1 < texels;
    vec4 e0 = exp(S(h, ivec2(sx + i, row)) - mx);
    vec4 e1 = two ? exp(S(h, ivec2(sx + i + 1, row)) - mx) : vec4(0.0);
    l4 += e0 + e1;
    ivec4 j0 = uJ0 + 4 * i + ivec4(0, 1, 2, 3);
    ivec4 j1 = j0 + 4;
    // Zero-weighted lanes past the last key read the last key's row, not
    // rows that may be unwritten or outside the cache (0 \xB7 NaN is NaN).
    j0 = min(j0, ivec4(uJ0 + uKeys - 1));
    j1 = min(j1, ivec4(uJ0 + uKeys - 1));
    if (uRing > 0) {
      j0 = j0 - (j0 / uRing) * uRing;
      j1 = j1 - (j1 / uRing) * uRing;
    }
    uvec4 a0 = texelFetch(uV, kvAt(vx, j0.x), 0);
    uvec4 a1 = texelFetch(uV, kvAt(vx, j0.y), 0);
    uvec4 a2 = texelFetch(uV, kvAt(vx, j0.z), 0);
    uvec4 a3 = texelFetch(uV, kvAt(vx, j0.w), 0);
    uvec4 b0 = texelFetch(uV, kvAt(vx, j1.x), 0);
    uvec4 b1 = texelFetch(uV, kvAt(vx, j1.y), 0);
    uvec4 b2 = texelFetch(uV, kvAt(vx, j1.z), 0);
    uvec4 b3 = texelFetch(uV, kvAt(vx, j1.w), 0);
    lo += e0.x * h2lo(a0) + e0.y * h2lo(a1) + e0.z * h2lo(a2) + e0.w * h2lo(a3);
    hi += e0.x * h2hi(a0) + e0.y * h2hi(a1) + e0.z * h2hi(a2) + e0.w * h2hi(a3);
    lo1 += e1.x * h2lo(b0) + e1.y * h2lo(b1) + e1.z * h2lo(b2) + e1.w * h2lo(b3);
    hi1 += e1.x * h2hi(b0) + e1.y * h2hi(b1) + e1.z * h2hi(b2) + e1.w * h2hi(b3);
  }
  lo += lo1;
  hi += hi1;
  float l = dot(l4, vec4(1.0));
  ${oc(e)}
}`}function cy(t,e,n=!1){let i=n?"<= -65504.0":"< -1e29",s=t/8,r=Array.from({length:e},(a,u)=>u),o=no(e);return`${j}
${o.map(a=>`uniform sampler2D ${a};`).join(`
`)}
uniform usampler2D uV;
uniform int uRows;
uniform int uRing;
uniform int uJ0;
uniform int uKeys;
uniform int uGroup;
uniform int uKt;
uniform int uPanelRows;
uniform int uVOff;
uniform int uSliceQ;
uniform int uChunkTexels;
uniform int uChunk0;
uniform int uSegRows;
uniform int uSegKeys;
uniform int uSegChunks;
${to}
${r.map(a=>`layout(location = ${3*a}) out vec4 o${3*a};
layout(location = ${3*a+1}) out vec4 o${3*a+1};
layout(location = ${3*a+2}) out vec4 o${3*a+2};`).join(`
`)}
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int qi = y % uSliceQ;
  // Chunk c of key segment s of this pass's keys (uSegChunks each): rows
  // from chunk uChunk0 on. The segment's scores are its own rows.
  int cg = y / uSliceQ - uChunk0;
  int s = cg / uSegChunks;
  int c = cg - s * uSegChunks;
  int g = x / ${s};
  int u = x - g * ${s};
  int kh = (g * ${e}) / uGroup;
  int r = s * uSegRows + g * uRows + qi;
  int panel = r / uPanelRows;
  int row = r - panel * uPanelRows;
  int sx = panel * uKt;
  int sj0 = uJ0 + s * uSegKeys;
  int texels = (max(0, min(uKeys - s * uSegKeys, uSegKeys)) + 3) / 4;
  int t0 = c * uChunkTexels;
  int t1 = min(texels, t0 + uChunkTexels);
  int vx = uVOff + kh * ${s} + u;
${r.map(a=>`  float mx${a};
  {
    vec4 m0 = vec4(-1e30);
    vec4 m1 = vec4(-1e30);
    int i = t0;
    for (; i + 1 < t1; i += 2) {
      m0 = max(m0, texelFetch(${o[a]}, ivec2(sx + i, row), 0));
      m1 = max(m1, texelFetch(${o[a]}, ivec2(sx + i + 1, row), 0));
    }
    if (i < t1) m0 = max(m0, texelFetch(${o[a]}, ivec2(sx + i, row), 0));
    m0 = max(m0, m1);
    mx${a} = max(max(m0.x, m0.y), max(m0.z, m0.w));
  }
  vec4 l${a} = vec4(0.0);
  vec4 lo${a} = vec4(0.0);
  vec4 hi${a} = vec4(0.0);`).join(`
`)}
${e===1?`  if (mx0 ${i}) {
    // Every key in the chunk masked: it adds nothing.
    o0 = vec4(0.0);
    o1 = vec4(0.0);
    o2 = vec4(-1e30, 0.0, 0.0, 0.0);
    return;
  }
  vec4 lo1 = vec4(0.0);
  vec4 hi1 = vec4(0.0);
  for (int i = t0; i < t1; i += 2) {
    bool two = i + 1 < t1;
    vec4 e0 = exp(texelFetch(uS, ivec2(sx + i, row), 0) - mx0);
    vec4 e1 = two ? exp(texelFetch(uS, ivec2(sx + i + 1, row), 0) - mx0) : vec4(0.0);
    l0 += e0 + e1;
    ivec4 j0 = sj0 + 4 * i + ivec4(0, 1, 2, 3);
    ivec4 j1 = j0 + 4;
    // Zero-weighted lanes past the last key read the last key's row, not
    // rows that may be unwritten or outside the cache (0 \xB7 NaN is NaN).
    j0 = min(j0, ivec4(uJ0 + uKeys - 1));
    j1 = min(j1, ivec4(uJ0 + uKeys - 1));
    if (uRing > 0) {
      j0 = j0 - (j0 / uRing) * uRing;
      j1 = j1 - (j1 / uRing) * uRing;
    }
    uvec4 a0 = texelFetch(uV, kvAt(vx, j0.x), 0);
    uvec4 a1 = texelFetch(uV, kvAt(vx, j0.y), 0);
    uvec4 a2 = texelFetch(uV, kvAt(vx, j0.z), 0);
    uvec4 a3 = texelFetch(uV, kvAt(vx, j0.w), 0);
    uvec4 b0 = texelFetch(uV, kvAt(vx, j1.x), 0);
    uvec4 b1 = texelFetch(uV, kvAt(vx, j1.y), 0);
    uvec4 b2 = texelFetch(uV, kvAt(vx, j1.z), 0);
    uvec4 b3 = texelFetch(uV, kvAt(vx, j1.w), 0);
    lo0 += e0.x * h2lo(a0) + e0.y * h2lo(a1) + e0.z * h2lo(a2) + e0.w * h2lo(a3);
    hi0 += e0.x * h2hi(a0) + e0.y * h2hi(a1) + e0.z * h2hi(a2) + e0.w * h2hi(a3);
    lo1 += e1.x * h2lo(b0) + e1.y * h2lo(b1) + e1.z * h2lo(b2) + e1.w * h2lo(b3);
    hi1 += e1.x * h2hi(b0) + e1.y * h2hi(b1) + e1.z * h2hi(b2) + e1.w * h2hi(b3);
  }
  lo0 += lo1;
  hi0 += hi1;`:`  // (A member whose keys are all masked here sums nothing: its max is
  // -1e30, so exp(score - max) is exp(0) = 1 for masked keys; its weights
  // are zeroed below.)
  for (int i = t0; i < t1; i++) {
    ivec4 j0 = min(sj0 + 4 * i + ivec4(0, 1, 2, 3), ivec4(uJ0 + uKeys - 1));
    if (uRing > 0) j0 = j0 - (j0 / uRing) * uRing;
    uvec4 a0 = texelFetch(uV, kvAt(vx, j0.x), 0);
    uvec4 a1 = texelFetch(uV, kvAt(vx, j0.y), 0);
    uvec4 a2 = texelFetch(uV, kvAt(vx, j0.z), 0);
    uvec4 a3 = texelFetch(uV, kvAt(vx, j0.w), 0);
    vec4 al0 = h2lo(a0), ah0 = h2hi(a0), al1 = h2lo(a1), ah1 = h2hi(a1);
    vec4 al2 = h2lo(a2), ah2 = h2hi(a2), al3 = h2lo(a3), ah3 = h2hi(a3);
${r.map(a=>`    {
      vec4 e = exp(texelFetch(${o[a]}, ivec2(sx + i, row), 0) - mx${a});
      l${a} += e;
      lo${a} += e.x * al0 + e.y * al1 + e.z * al2 + e.w * al3;
      hi${a} += e.x * ah0 + e.y * ah1 + e.z * ah2 + e.w * ah3;
    }`).join(`
`)}
  }`}
${r.map(a=>`  bool dead${a} = mx${a} ${i};
  o${3*a} = dead${a} ? vec4(0.0) : lo${a};
  o${3*a+1} = dead${a} ? vec4(0.0) : hi${a};
  o${3*a+2} = dead${a} ? vec4(-1e30, 0.0, 0.0, 0.0) : vec4(mx${a}, dot(l${a}, vec4(1.0)), 0.0, 0.0);`).join(`
`)}
}`}function ly(t,e,n){let i=t/8,s=Array.from({length:3*n},(o,a)=>`uP${a}`),r=o=>{let a=`texelFetch(uP${3*(n-1)+o}, p, 0)`;for(let u=n-2;u>=0;u--)a=`hm == ${u} ? texelFetch(uP${3*u+o}, p, 0) : ${a}`;return a};return`${j}
${s.map(o=>`uniform sampler2D ${o};`).join(`
`)}
uniform usampler2D uQKVG;
uniform int uM0;
uniform int uSliceQ;
uniform int uChunks;
uniform int uGateTexel;
out uvec4 o;
int hm;
vec4 P0(ivec2 p) { return ${r(0)}; }
vec4 P1(ivec2 p) { return ${r(1)}; }
vec4 P2(ivec2 p) { return ${r(2)}; }
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${i};
  hm = h % ${n};
  int px = (h / ${n}) * ${i} + (x - h * ${i});
  int qi = m - uM0;
  float mx = -1e30;
  for (int c = 0; c < uChunks; c++)
    mx = max(mx, P2(ivec2(px, c * uSliceQ + qi)).x);
  float l = 0.0;
  vec4 lo = vec4(0.0);
  vec4 hi = vec4(0.0);
  for (int c = 0; c < uChunks; c++) {
    ivec2 p = ivec2(px, c * uSliceQ + qi);
    vec2 ml = P2(p).xy;
    float w = exp(ml.x - mx);
    l += ml.y * w;
    lo += w * P0(p);
    hi += w * P1(p);
  }
  ${oc(e)}
}`}function hy(t,e,n=1,i=!0,s=!1){let r=s?"<= -65504.0":"< -1e29",o=t/8,a=Array.from({length:e},(l,f)=>f),u=no(e),c=l=>Array.from({length:l},(f,p)=>p),h=l=>`${c(l).map(f=>`    ivec4 j${f} = min(sj0 + 4 * (i + ${f}) + ivec4(0, 1, 2, 3), ivec4(uJ0 + uKeys - 1));
    if (uRing > 0) j${f} = j${f} - (j${f} / uRing) * uRing;
    uvec4 a${f}0 = texelFetch(uV, kvAt(vx, j${f}.x), 0);
    uvec4 a${f}1 = texelFetch(uV, kvAt(vx, j${f}.y), 0);
    uvec4 a${f}2 = texelFetch(uV, kvAt(vx, j${f}.z), 0);
    uvec4 a${f}3 = texelFetch(uV, kvAt(vx, j${f}.w), 0);
${a.map(p=>`    vec4 s${p}_${f} = texelFetch(${u[p]}, ivec2(sx + i + ${f}, row), 0);`).join(`
`)}`).join(`
`)}
${a.map(f=>`    {
${i?`      float m = mx${f};
${c(l).map(p=>`      m = max(m, max(max(s${f}_${p}.x, s${f}_${p}.y), max(s${f}_${p}.z, s${f}_${p}.w)));`).join(`
`)}
      float scale = exp(mx${f} - m);
      mx${f} = m;
      l${f} *= scale;
      lo${f} *= scale;
      hi${f} *= scale;`:`      float m = mx${f};`}
${c(l).map(p=>`      {
        vec4 e = exp(s${f}_${p} - m);
        l${f} += e;
        lo${f} += e.x * h2lo(a${p}0) + e.y * h2lo(a${p}1) + e.z * h2lo(a${p}2) + e.w * h2lo(a${p}3);
        hi${f} += e.x * h2hi(a${p}0) + e.y * h2hi(a${p}1) + e.z * h2hi(a${p}2) + e.w * h2hi(a${p}3);
      }`).join(`
`)}
    }`).join(`
`)}`;return`${j}
${u.map(l=>`uniform sampler2D ${l};`).join(`
`)}
uniform usampler2D uV;
uniform int uRows;
uniform int uRing;
uniform int uJ0;
uniform int uKeys;
uniform int uGroup;
uniform int uKt;
uniform int uPanelRows;
uniform int uVOff;
uniform int uSliceQ;
uniform int uChunkTexels;
uniform int uSegRows;
uniform int uSegKeys;
uniform int uSegChunks;
uniform int uOutPanels;
uniform int uOutPanelW;
${to}
${a.map(l=>`layout(location = ${3*l}) out vec4 o${3*l};
layout(location = ${3*l+1}) out vec4 o${3*l+1};
layout(location = ${3*l+2}) out vec4 o${3*l+2};`).join(`
`)}
void main() {
  int px = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int op = px / uOutPanelW;
  int x = px - op * uOutPanelW;
  int qi = y % uSliceQ;
  int k = (y / uSliceQ) * uOutPanels + op;
  int s = k / uSegChunks;
  int c = k - s * uSegChunks;
  int g = x / ${o};
  int u = x - g * ${o};
  int kh = (g * ${e}) / uGroup;
  int r = s * uSegRows + g * uRows + qi;
  int panel = r / uPanelRows;
  int row = r - panel * uPanelRows;
  int sx = panel * uKt;
  int sj0 = uJ0 + s * uSegKeys;
  int texels = (max(0, min(uKeys - s * uSegKeys, uSegKeys)) + 3) / 4;
  int t0 = c * uChunkTexels;
  int t1 = min(texels, t0 + uChunkTexels);
  int vx = uVOff + kh * ${o} + u;
${a.map(l=>`  float mx${l} = -1e30;
  vec4 l${l} = vec4(0.0);
  vec4 lo${l} = vec4(0.0);
  vec4 hi${l} = vec4(0.0);`).join(`
`)}
  // (Masked keys score -1e30. Until a member's first live key its max is
  // -1e30 too, so what it sums meanwhile is scaled by exp(-1e30 - max) = 0
  // at that key; a member with none is written empty below.)
${i?"":`  // Each member's max over the chunk first (the scores are read again
  // below, from the cache), so the sums need no rescaling.
  for (int i = t0; i < t1; i++) {
${a.map(l=>`    vec4 s${l} = texelFetch(${u[l]}, ivec2(sx + i, row), 0);
    mx${l} = max(mx${l}, max(max(s${l}.x, s${l}.y), max(s${l}.z, s${l}.w)));`).join(`
`)}
  }
`}  int i = t0;
${n>1?`  for (; i + ${n-1} < t1; i += ${n}) {
${h(n)}
  }
`:""}  for (; i < t1; i++) {
${h(1)}
  }
${a.map(l=>`  bool dead${l} = mx${l} ${r};
  o${3*l} = dead${l} ? vec4(0.0) : lo${l};
  o${3*l+1} = dead${l} ? vec4(0.0) : hi${l};
  o${3*l+2} = dead${l} ? vec4(-1e30, 0.0, 0.0, 0.0) : vec4(mx${l}, dot(l${l}, vec4(1.0)), 0.0, 0.0);`).join(`
`)}
}`}var cn=8;function fy(t,e,n){let i=t/8,s=Array.from({length:3*n},(o,a)=>`uP${a}`),r=o=>{let a=`texelFetch(uP${3*(n-1)+o}, p, 0)`;for(let u=n-2;u>=0;u--)a=`hm == ${u} ? texelFetch(uP${3*u+o}, p, 0) : ${a}`;return a};return`${j}
${s.map(o=>`uniform sampler2D ${o};`).join(`
`)}
uniform usampler2D uQKVG;
uniform int uM0;
uniform int uSliceQ;
uniform int uChunks;
uniform int uGateTexel;
uniform int uOutPanels;
uniform int uOutPanelW;
out uvec4 o;
int hm;
vec4 P0(ivec2 p) { return ${r(0)}; }
vec4 P1(ivec2 p) { return ${r(1)}; }
vec4 P2(ivec2 p) { return ${r(2)}; }
ivec2 at(int px, int c, int qi) {
  int row = c / uOutPanels;
  return ivec2(px + (c - row * uOutPanels) * uOutPanelW, row * uSliceQ + qi);
}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${i};
  hm = h % ${n};
  int px = (h / ${n}) * ${i} + (x - h * ${i});
  int qi = m - uM0;
  // One pass over the chunks, ${cn} at a time (their reads go out
  // together: a writing step's combine is a few hundred fragments, so each
  // waits out its reads' latency), the running max rescaling the sums.
  // (An empty chunk, max -1e30 and sums 0, adds nothing; every query has
  // a live key, itself.)
  float mx = -1e30;
  float l = 0.0;
  vec4 lo = vec4(0.0);
  vec4 hi = vec4(0.0);
  int c = 0;
  for (; c + ${cn-1} < uChunks; c += ${cn}) {
${Array.from({length:cn},(o,a)=>`    ivec2 p${a} = at(px, c + ${a}, qi);
    vec2 m${a} = P2(p${a}).xy;
    vec4 a${a} = P0(p${a});
    vec4 b${a} = P1(p${a});`).join(`
`)}
    float mn = max(mx, ${Array.from({length:cn},(o,a)=>`m${a}.x`).reduce((o,a)=>`max(${o}, ${a})`)});
    float scale = exp(mx - mn);
${Array.from({length:cn},(o,a)=>`    float w${a} = exp(m${a}.x - mn);`).join(`
`)}
    l = l * scale + ${Array.from({length:cn},(o,a)=>`m${a}.y * w${a}`).join(" + ")};
    lo = lo * scale + ${Array.from({length:cn},(o,a)=>`w${a} * a${a}`).join(" + ")};
    hi = hi * scale + ${Array.from({length:cn},(o,a)=>`w${a} * b${a}`).join(" + ")};
    mx = mn;
  }
  for (; c < uChunks; c++) {
    ivec2 p = at(px, c, qi);
    vec2 ml = P2(p).xy;
    float mn = max(mx, ml.x);
    float scale = exp(mx - mn);
    float w = exp(ml.x - mn);
    l = l * scale + ml.y * w;
    lo = lo * scale + w * P0(p);
    hi = hi * scale + w * P1(p);
    mx = mn;
  }
  ${oc(e)}
}`}function py(t){let e=t/8;return`${j}
uniform usampler2D uQKVG;
uniform int uBase;
uniform int uRowOffset;
uniform int uXOff;
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x) - uXOff;
  int m = int(gl_FragCoord.y) - uRowOffset;
  int head = x / ${e};
  int t = uBase + head * ${2*e} + (x % ${e}) * 2;
  o = packH2(pf(uQKVG, t, m), pf(uQKVG, t + 1, m));
}`}var io=`${j}
uniform usampler2D uGU;
uniform int uHalf;
out uvec4 o;
vec4 silu(vec4 g) { return g / (1.0 + exp(-g)); }
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 a = silu(pf(uGU, 2 * x, m)) * pf(uGU, uHalf + 2 * x, m);
  vec4 b = silu(pf(uGU, 2 * x + 1, m)) * pf(uGU, uHalf + 2 * x + 1, m);
  o = packH2(a, b);
}`,Tn=`${j}
uniform usampler2D uX;
out vec4 o;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  uvec4 u = texelFetch(uX, ivec2(p.x >> 1, p.y), 0);
  o = (p.x & 1) == 0 ? h2lo(u) : h2hi(u);
}`,Zn=`${j}
uniform sampler2D uX;
out vec4 o;
void main() {
  o = texelFetch(uX, ivec2(gl_FragCoord.xy), 0);
}`,so=`
uniform int uLogitRows;
/* The head's K-slices to add up (1: summed already), uHeadStride rows apart. */
uniform int uHeadSplit;
uniform int uHeadStride;
/*
 * Where the batch's rows see tokens otherwise than the mask: (token, state,
 * first row, end row), state 0, 1 or 3 as the mask's (see PenaltyWindow.ahead).
 */
uniform ivec4 uSeenRows[16];
uniform int uSeenRowCount;
/* The batch row that logits row 0 is (when rows are picked one at a time). */
uniform int uPenaltyRow0;
uniform usampler2D uAllowed;
uniform int uAllowedEnabled;
uniform int uAllowedWidth;
uniform int uAllowedRows;
uniform int uAllowedStride;
uniform float uPresencePenalty;
/*
 * Token id's logit with the repetition penalty for row r of a batch: the
 * mask's seen tokens, as uSeenRows changes them for that row (the drafts
 * it has read, and what they pushed out of the penalty window).
 */
float penalized(float v, uint m, int id, int r) {
  if (uAllowedEnabled != 0) {
    int word = id >> 5;
    int maskRow = uAllowedRows == 1 ? 0 : r;
    if (maskRow >= uAllowedRows) return -1e30;
    uint bits = texelFetch(uAllowed, ivec2(word % uAllowedWidth, word / uAllowedWidth + maskRow * uAllowedStride), 0).x;
    if ((bits & (1u << uint(id & 31))) == 0u) return -1e30;
  }
  if (m == 2u) return -1e30;
  int state = int(m);
  for (int k = 0; k < 16; k++) {
    if (k >= uSeenRowCount) break;
    ivec4 s = uSeenRows[k];
    if (s.x == id && r >= s.z && r < s.w) state = s.y;
  }
  bool seen = state == 1 || state == 3;
  if (seen) v = v < 0.0 ? v * uPenalty : v / uPenalty;
  /* The presence penalty on every token in the window, the prompt's too, as llama.cpp applies it. */
  return seen ? v - uPresencePenalty : v;
}
vec4 chunkTexel(int c, int t, int r) {
  int texel = c * 64 + t;
  ivec2 p = ivec2(texel % uOutW, texel / uOutW);
  vec4 v = vec4(0.0);
  for (int s = 0; s < 4; s++) {
    if (s >= uHeadSplit) break;
    v += texelFetch(uLogits, ivec2(p.x, p.y + r * uLogitRows + s * uHeadStride), 0);
  }
  int base = 4 * p.x;
  int id = 4 * texel;
  return vec4(
    penalized(v.x, texelFetch(uMask, ivec2(base, p.y), 0).x, id, r + uPenaltyRow0),
    penalized(v.y, texelFetch(uMask, ivec2(base + 1, p.y), 0).x, id + 1, r + uPenaltyRow0),
    penalized(v.z, texelFetch(uMask, ivec2(base + 2, p.y), 0).x, id + 2, r + uPenaltyRow0),
    penalized(v.w, texelFetch(uMask, ivec2(base + 3, p.y), 0).x, id + 3, r + uPenaltyRow0));
}`,ac=`${j}
uniform sampler2D uLogits;
uniform usampler2D uMask;
uniform int uOutW;
uniform float uPenalty;
${so}
out vec4 o;
void main() {
  int c = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  float mx = -1e30;
  for (int t = 0; t < 64; t++) {
    vec4 v = chunkTexel(c, t, r);
    mx = max(mx, max(max(v.x, v.y), max(v.z, v.w)));
  }
  o = vec4(mx, 0.0, 0.0, 0.0);
}`,ro=`${j}
uniform sampler2D uLogits;
uniform usampler2D uMask;
uniform int uOutW;
uniform float uPenalty;
${so}
out vec4 o;
void main() {
  int c = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  float mx = -3e38;
  int at = 0;
  for (int t = 0; t < 64; t++) {
    vec4 v = chunkTexel(c, t, r);
    if (v.x > mx) { mx = v.x; at = 4 * t; }
    if (v.y > mx) { mx = v.y; at = 4 * t + 1; }
    if (v.z > mx) { mx = v.z; at = 4 * t + 2; }
    if (v.w > mx) { mx = v.w; at = 4 * t + 3; }
  }
  o = vec4(mx, float(at), 0.0, 0.0);
}`,ps=`${j}
uniform sampler2D uMax;
uniform int uChunks;
uniform int uRow;
out uvec4 o;
void main() {
  float t0 = -3e38, t1 = -3e38, t2 = -3e38, t3 = -3e38, t4 = -3e38, t5 = -3e38, t6 = -3e38, t7 = -3e38;
  int b0 = 0, b1 = 1, b2 = 2, b3 = 3, b4 = 4, b5 = 5, b6 = 6, b7 = 7;
  for (int i = 0; i < uChunks; i += 8) {
    float v0 = texelFetch(uMax, ivec2(i, uRow), 0).x;
    float v1 = i + 1 < uChunks ? texelFetch(uMax, ivec2(i + 1, uRow), 0).x : -3e38;
    float v2 = i + 2 < uChunks ? texelFetch(uMax, ivec2(i + 2, uRow), 0).x : -3e38;
    float v3 = i + 3 < uChunks ? texelFetch(uMax, ivec2(i + 3, uRow), 0).x : -3e38;
    float v4 = i + 4 < uChunks ? texelFetch(uMax, ivec2(i + 4, uRow), 0).x : -3e38;
    float v5 = i + 5 < uChunks ? texelFetch(uMax, ivec2(i + 5, uRow), 0).x : -3e38;
    float v6 = i + 6 < uChunks ? texelFetch(uMax, ivec2(i + 6, uRow), 0).x : -3e38;
    float v7 = i + 7 < uChunks ? texelFetch(uMax, ivec2(i + 7, uRow), 0).x : -3e38;
    if (v0 > t0) { t0 = v0; b0 = i; }
    if (v1 > t1) { t1 = v1; b1 = i + 1; }
    if (v2 > t2) { t2 = v2; b2 = i + 2; }
    if (v3 > t3) { t3 = v3; b3 = i + 3; }
    if (v4 > t4) { t4 = v4; b4 = i + 4; }
    if (v5 > t5) { t5 = v5; b5 = i + 5; }
    if (v6 > t6) { t6 = v6; b6 = i + 6; }
    if (v7 > t7) { t7 = v7; b7 = i + 7; }
  }
  // Merged with ties to the lower index, as CHUNK_RANK ranks them.
  float top = t0;
  int best = b0;
  if (t1 > top || (t1 == top && b1 < best)) { top = t1; best = b1; }
  if (t2 > top || (t2 == top && b2 < best)) { top = t2; best = b2; }
  if (t3 > top || (t3 == top && b3 < best)) { top = t3; best = b3; }
  if (t4 > top || (t4 == top && b4 < best)) { top = t4; best = b4; }
  if (t5 > top || (t5 == top && b5 < best)) { top = t5; best = b5; }
  if (t6 > top || (t6 == top && b6 < best)) { top = t6; best = b6; }
  if (t7 > top || (t7 == top && b7 < best)) { top = t7; best = b7; }
  int at = int(texelFetch(uMax, ivec2(best, uRow), 0).y);
  o = uvec4(uint(best * 256 + at), 0u, 0u, 0u);
}`,uc=ps.replace("uniform int uRow;","").replace(`out uvec4 o;
void main() {`,`out vec4 o;
void main() {
  int uRow = int(gl_FragCoord.y);`).replace("o = uvec4(uint(best * 256 + at), 0u, 0u, 0u);","o = vec4(float(best * 256 + at), top, 0.0, 0.0);"),$p=new Map;function ei(t,e){let n=$p.get(t);n||(n=new Map,$p.set(t,n));let i=n.get(e);return i===void 0&&(i=t.replace("uniform int uChunks;",`const int uChunks = ${e};`),n.set(e,i)),i}var oo=`${j}
uniform sampler2D uMax;
uniform int uChunks;
out vec4 o;
void main() {
  int c = int(gl_FragCoord.x);
  int row = int(gl_FragCoord.y);
  float mine = texelFetch(uMax, ivec2(c, row), 0).x;
  int rank = 0;
  for (int i = 0; i < uChunks; i++) {
    float v = texelFetch(uMax, ivec2(i, row), 0).x;
    if (v > mine || (v == mine && i < c)) rank++;
  }
  o = vec4(float(rank), 0.0, 0.0, 0.0);
}`,ao=`${j}
uniform sampler2D uRank;
uniform int uChunks;
out vec4 o;
void main() {
  int r = int(gl_FragCoord.x);
  int row = int(gl_FragCoord.y);
  int c = 0;
  for (int i = 0; i < uChunks; i++) {
    if (int(texelFetch(uRank, ivec2(i, row), 0).x) == r) c = i;
  }
  o = vec4(float(c), 0.0, 0.0, 0.0);
}`,cc=`${j}
uniform sampler2D uLogits;
uniform usampler2D uMask;
uniform sampler2D uByRank;
uniform usampler2D uIds;
uniform int uOutW;
uniform float uPenalty;
uniform int uCount;
${so}
out vec4 o;
void main() {
  // Row row \xB7 uCount + k: row's chunk ranked k; then its index (texel 64)
  // and the ids texture's first id (texel 65: CHUNK_ARGMAX's guess).
  int t = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int row = y / uCount;
  int k = y - row * uCount;
  int c = int(texelFetch(uByRank, ivec2(k, row), 0).x);
  o = t < 64
    ? chunkTexel(c, t, row)
    : t == 64
      ? vec4(float(c), 0.0, 0.0, 0.0)
      : vec4(float(texelFetch(uIds, ivec2(0, 0), 0).x), 0.0, 0.0, 0.0);
}`,lc=`${j}
uniform sampler2D uMax;
uniform sampler2D uLogits;
uniform usampler2D uMask;
uniform int uOutW;
uniform int uChunks;
uniform int uRow;
uniform float uPenalty;
${so}
out uvec4 o;
void main() {
  int best = 0;
  float top = texelFetch(uMax, ivec2(0, uRow), 0).x;
  for (int i = 1; i < uChunks; i++) {
    float v = texelFetch(uMax, ivec2(i, uRow), 0).x;
    if (v > top) { top = v; best = i; }
  }
  float b = -3e38;
  int at = 0;
  for (int t = 0; t < 64; t++) {
    vec4 v = chunkTexel(best, t, uRow);
    for (int c = 0; c < 4; c++) {
      float vc = comp(v, c);
      if (vc > b) { b = vc; at = 4 * t + c; }
    }
  }
  o = uvec4(uint(best * 256 + at), 0u, 0u, 0u);
}`,ds=`${j}
uniform usampler2D uX;
uniform int uPos0;
uniform int uRow0;
uniform int uMod;
out uvec4 o;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy);
  int pos = uPos0 + (p.y - uRow0);
  o = texelFetch(uX, ivec2(p.x, pos % uMod), 0);
}`,Pp=`
uniform usampler2D uNative;
uniform int uX0;
uniform int uY0;
uint nativeWord(int base, int y, int word) {
  return comp(texelFetch(uNative, ivec2(base + (word >> 2), y), 0), word & 3);
}
uvec4 expandQ6(int block, int row, int j, int y) {
  int base = (block * 4 + row) * 13;
  int n = j >> 7;
  int part = (j >> 5) & 3;
  int lane = j & 31;
  uint ql = nativeWord(base, y, (n * 64 + lane + (part & 1) * 32) >> 2);
  uint qh = nativeWord(base, y, (128 + n * 32 + lane) >> 2);
  uvec4 shifts = uvec4(0u, 8u, 16u, 24u);
  uvec4 lo = (uvec4(ql) >> shifts) & 255u;
  uvec4 hi = (uvec4(qh) >> shifts) & 255u;
  uvec4 q = ((lo >> uint((part >> 1) * 4)) & 15u) | (((hi >> uint(part * 2)) & 3u) << 4u);
  if ((j & 15) == 0) {
    int at = 192 + (j >> 4);
    uint scale = (nativeWord(base, y, at >> 2) >> uint((at & 3) * 8)) & 255u;
    q |= ((uvec4(scale) >> uvec4(0u, 2u, 4u, 6u)) & 3u) << 6u;
  }
  return q;
}`,hc=`${j}${Pp}
out vec4 o;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy) - ivec2(uX0, uY0);
  o = vec4(expandQ6(p.x >> 8, (p.x >> 6) & 3, (p.x & 63) * 4, p.y)) / 255.0;
}`,fc=`${j}${Pp}
uint dot4(uvec4 v) { return v.x | v.y | v.z | v.w; }
out uvec4 o;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy) - ivec2(uX0, uY0);
  int block = p.x >> 6;
  int k = p.x & 63;
  int j0 = (k >> 3) * 32 + ((k >> 2) & 1) * 16;
  uvec4 b0 = expandQ6(block, k & 3, j0, p.y);
  uvec4 b1 = expandQ6(block, k & 3, j0 + 4, p.y);
  uvec4 b2 = expandQ6(block, k & 3, j0 + 8, p.y);
  uvec4 b3 = expandQ6(block, k & 3, j0 + 12, p.y);
  uvec4 shifts = uvec4(0u, 8u, 16u, 24u);
  o = uvec4(dot4(b0 << shifts), dot4(b1 << shifts), dot4(b2 << shifts), dot4(b3 << shifts));
}`,qp=`
// Low nibbles (lo) and high nibbles (hi) of 4 bytes.
void nibbles(vec4 B, out vec4 lo, out vec4 hi) { hi = floor(B * 0.0625); lo = B - 16.0 * hi; }
// The four 2-bit fields of 4 bytes, lowest first.
void pairs(vec4 B, out vec4 h0, out vec4 h1, out vec4 h2, out vec4 h3) {
  vec4 t1 = floor(B * 0.25);
  h0 = B - 4.0 * t1;
  vec4 t2 = floor(t1 * 0.25);
  h1 = t1 - 4.0 * t2;
  h3 = floor(t2 * 0.25);
  h2 = t2 - 4.0 * h3;
}
// An int8 scale from its byte.
float sc8(float b) { return b < 128.0 ? b : b - 256.0; }`;function Np(t){let e="xyzw",n=[],i=s=>n.push(`    ${s}`);i("vec4 s = vec4(0.0);");for(let s of[0,1])for(let r=0;r<8;r++){let o=r&1?"h2hi":"h2lo";i("{");for(let a=0;a<4;a++)i(`  vec4 A${a} = ${o}(texelFetch(uA, ivec2(sb * 32 + ${16*s+4*a+(r>>1)}, m), 0));`);for(let a of[0,1,2,3]){i("  {"),i(`    int t0 = wx + (sb * 4 + ${a}) * 52;`),i("    vec4 a0, a1, b0, b1, h0, h1, h2, h3;"),i(`    nibbles(vec4(texelFetch(uW, ivec2(t0 + ${16*s+r}, gr), 0)), a0, a1);`),i(`    nibbles(vec4(texelFetch(uW, ivec2(t0 + ${16*s+8+r}, gr), 0)), b0, b1);`),i(`    pairs(vec4(texelFetch(uW, ivec2(t0 + ${32+8*s+r}, gr), 0)), h0, h1, h2, h3);`),i(`    vec4 SA = vec4(texelFetch(uW, ivec2(t0 + ${48+2*s}, gr), 0));`),i(`    vec4 SB = vec4(texelFetch(uW, ivec2(t0 + ${49+2*s}, gr), 0));`);let u=e[r>>2],c=e[(r>>2)+2];i(`    s.${e[a]} += sc8(SA.${u}) * dot(a0 + 16.0 * h0 - 32.0, A0)`),i(`      + sc8(SA.${c}) * dot(b0 + 16.0 * h1 - 32.0, A1)`),i(`      + sc8(SB.${u}) * dot(a1 + 16.0 * h2 - 32.0, A2)`),i(`      + sc8(SB.${c}) * dot(b1 + 16.0 * h3 - 32.0, A3);`),i("  }")}i("}")}return i("acc += d * s;"),`${j}${qp}
uniform usampler2D uA;
uniform usampler2D uW;
uniform sampler2D uS;
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uG;
uniform int uOutW;
uniform int uLogitRows;
${t.split?uo:""}
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int m = y / uLogitRows;
  y -= m * uLogitRows;
${t.split?co:lo}
  int g = y * uOutW + x;
  if (g >= uG) { o = vec4(0.0); return; }
  int col = g / uH;
  int gr = g - col * uH;
  int wx = col * uRowTexels;
  int sx = col * uKb;
  vec4 acc = vec4(0.0);
  for (int sb = sb0; sb < sb1; sb++) {
    vec4 d = texelFetch(uS, ivec2(sx + sb, gr), 0);
${n.join(`
`)}
  }
  o = acc;
}`}var uo=`uniform int uKbSlice;
uniform int uRows;`,co=`  int slice = m / uRows;
  m -= slice * uRows;
  int sb0 = slice * uKbSlice;
  int sb1 = min(uKb, sb0 + uKbSlice);`,lo=`  int sb0 = 0;
  int sb1 = uKb;`,pc=Np({split:!1}),dc=Np({split:!0}),mc=`
const uvec4 BYTE_SHIFT = uvec4(0u, 8u, 16u, 24u);
// 4 6-bit values in the bytes of q, minus 32: each byte as the mantissa
// of a half whose exponent makes it 1024 + byte, two to an unpackHalf2x16.
vec4 q6v(uint q) {
  vec2 e = unpackHalf2x16((q & 0x00FF00FFu) | 0x64006400u);
  vec2 f = unpackHalf2x16(((q >> 8u) & 0x00FF00FFu) | 0x64006400u);
  return vec4(e.x, f.x, e.y, f.y) - 1056.0;
}
// The 6-bit values of groups 0..3 (see Q6_K_UNPACK) for 4 word positions,
// one a byte, from ql word a, ql word b (32 bytes on) and qh word h.
uint q6g0(uint a, uint h) { return (a & 0x0F0F0F0Fu) | ((h & 0x03030303u) << 4u); }
uint q6g1(uint b, uint h) { return (b & 0x0F0F0F0Fu) | ((h & 0x0C0C0C0Cu) << 2u); }
uint q6g2(uint a, uint h) { return ((a >> 4u) & 0x0F0F0F0Fu) | (h & 0x30303030u); }
uint q6g3(uint b, uint h) { return ((b >> 4u) & 0x0F0F0F0Fu) | ((h >> 2u) & 0x30303030u); }
// An int8 scale: byte b of u.
float sc8w(uint u, uint b) { return float(int(u << (24u - 8u * b)) >> 24); }`;function dy(t){let e="xyzw",n=[],i=r=>n.push(`    ${r}`);i("int n = (q >> 1) & 1;"),i("int hw = q & 1;"),i(`int a0 = ${t.prescaled?"uAOff + ":""}sb * 32 + 16 * n + 2 * hw;`);let s=t.prescaled?"uRowA0 + m":"m";for(let r=0;r<2;r++)for(let o=0;o<4;o++)i(`uvec4 u${r}${o} = texelFetch(uA, ivec2(a0 + ${4*o+r}, ${s}), 0);`),i(`vec4 A${2*r}${o} = h2lo(u${r}${o}); vec4 A${2*r+1}${o} = h2hi(u${r}${o});`);i("int qa = 4 * n + hw;"),i("int qh = 8 + 2 * n + hw;"),i("uint b0 = uint(hw), b2 = uint(hw + 2);");for(let r of[0,1,2,3]){i("{"),i(`  int t = wx + (sb * 4 + ${r}) * 13;`),i("  uvec4 QA = texelFetch(uW, ivec2(t + qa, gr), 0);"),i("  uvec4 QB = texelFetch(uW, ivec2(t + qa + 2, gr), 0);"),i("  uvec4 QH = texelFetch(uW, ivec2(t + qh, gr), 0);"),i(`  uvec2 SS = n == 0 ? S${r}.xy : S${r}.zw;`),i("  vec4 p = vec4(0.0);");for(let o=0;o<4;o++){let a=e[o];i(`  p += vec4(dot(q6v(q6g0(QA.${a}, QH.${a})), A${o}0), dot(q6v(q6g1(QB.${a}, QH.${a})), A${o}1), dot(q6v(q6g2(QA.${a}, QH.${a})), A${o}2), dot(q6v(q6g3(QB.${a}, QH.${a})), A${o}3));`)}i(`  P.${e[r]} += dot(p, vec4(sc8w(SS.x, b0), sc8w(SS.x, b2), sc8w(SS.y, b0), sc8w(SS.y, b2)));`),i("}")}return`${j}${mc}
uniform usampler2D uA;
uniform usampler2D uW;
uniform sampler2D uS;
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
uniform int uG;
uniform int uOutW;
uniform int uLogitRows;
${t.split?uo:""}
${t.prescaled?`${ln}
uniform int uAOff;
uniform int uRowA0;`:""}
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int m = y / uLogitRows;
  y -= m * uLogitRows;
${t.split?co:lo}
  int g = y * uOutW + x;
  if (g >= uG) { o = vec4(0.0); return; }
  int col = g / uH;
  int gr = g - col * uH;
  int wx = col * uRowTexels;
  int sx = col * uKb;
  vec4 acc = vec4(0.0);
  for (int sb = sb0; sb < sb1; sb++) {
    vec4 d = texelFetch(uS, ivec2(sx + sb, gr), 0);
    uvec4 S0 = texelFetch(uW, ivec2(wx + (sb * 4) * 13 + 12, gr), 0);
    uvec4 S1 = texelFetch(uW, ivec2(wx + (sb * 4 + 1) * 13 + 12, gr), 0);
    uvec4 S2 = texelFetch(uW, ivec2(wx + (sb * 4 + 2) * 13 + 12, gr), 0);
    uvec4 S3 = texelFetch(uW, ivec2(wx + (sb * 4 + 3) * 13 + 12, gr), 0);
    vec4 P = vec4(0.0);
    for (int q = 0; q < 4; q++) {
${n.join(`
`)}
    }
    acc += d * P;
  }
  o = ${t.prescaled?"acc * (rmsScale(uRowA0 + m) * 32.0)":"acc"};
}`}var Sp=new Map;function gc(t){let e=`${t.split} ${t.prescaled}`,n=Sp.get(e);return n||Sp.set(e,n=dy(t)),n}var Op=`
// Weight 4t + k's top 2 bits (lo) and 16 + 4t + k's (hi) from a high texel.
void q6High(vec4 t, out vec4 lo, out vec4 hi) {
  vec4 v = floor(t.wzyx * 15.0 + 0.5);
  hi = floor(v * 0.25);
  lo = v - 4.0 * hi;
}
float sc8w(uint u, uint b) { return float(int(u << (24u - 8u * b)) >> 24); }`;function my(t){let e="xyzw",n=[];for(let i of[0,1,2,3]){let s=r=>`texelFetch(uW, ivec2(wx + k * 32 + ${i*8+r}, gr), 0).wzyx`;n.push(`      {
        float lo0 = dot(${s(0)}, A0) + dot(${s(1)}, A1) + dot(${s(2)}, A2) + dot(${s(3)}, A3);
        float lo1 = dot(${s(4)}, A4) + dot(${s(5)}, A5) + dot(${s(6)}, A6) + dot(${s(7)}, A7);
        vec4 a, b, c, d2, e, f, g2, h;
        q6High(texelFetch(uHigh, ivec2(hx + k * 16 + ${i*4}, gr), 0), a, b);
        q6High(texelFetch(uHigh, ivec2(hx + k * 16 + ${i*4+1}, gr), 0), c, d2);
        q6High(texelFetch(uHigh, ivec2(hx + k * 16 + ${i*4+2}, gr), 0), e, f);
        q6High(texelFetch(uHigh, ivec2(hx + k * 16 + ${i*4+3}, gr), 0), g2, h);
        float hi0 = dot(a, A0) + dot(c, A1) + dot(e, A2) + dot(g2, A3);
        float hi1 = dot(b, A4) + dot(d2, A5) + dot(f, A6) + dot(h, A7);
        uint w = comp(SC${i}, kb >> 1);
        P.${e[i]} += sc8w(w, b0) * (15.0 * lo0 + 16.0 * hi0 - 32.0 * sa0) + sc8w(w, b0 + 1u) * (15.0 * lo1 + 16.0 * hi1 - 32.0 * sa1);
      }`)}return`${j}${Op}
uniform usampler2D uA;
uniform sampler2D uW;
uniform sampler2D uHigh;
uniform sampler2D uS;
uniform usampler2D uSub;
uniform int uKb;
uniform int uH;
uniform int uG;
uniform int uOutW;
uniform int uLogitRows;
uniform int uCol0;
${t.split?uo:""}
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int m = y / uLogitRows;
  y -= m * uLogitRows;
${t.split?co:lo}
  int g = y * uOutW + x;
  if (g >= uG) { o = vec4(0.0); return; }
  int col = g / uH;
  int gr = g - col * uH;
  int lc = col - uCol0;
  int wx = lc * uKb * 256;
  int hx = lc * uKb * 128;
  int sx = lc * uKb;
  vec4 acc = vec4(0.0);
  for (int sb = sb0; sb < sb1; sb++) {
    vec4 dd = texelFetch(uS, ivec2(sx + sb, gr), 0);
    uvec4 SC0 = texelFetch(uSub, ivec2((sx + sb) * 4, gr), 0);
    uvec4 SC1 = texelFetch(uSub, ivec2((sx + sb) * 4 + 1, gr), 0);
    uvec4 SC2 = texelFetch(uSub, ivec2((sx + sb) * 4 + 2, gr), 0);
    uvec4 SC3 = texelFetch(uSub, ivec2((sx + sb) * 4 + 3, gr), 0);
    vec4 P = vec4(0.0);
    for (int kb = 0; kb < 8; kb++) {
      int k = sb * 8 + kb;
      uvec4 u0 = texelFetch(uA, ivec2(k * 4, m), 0);
      uvec4 u1 = texelFetch(uA, ivec2(k * 4 + 1, m), 0);
      uvec4 u2 = texelFetch(uA, ivec2(k * 4 + 2, m), 0);
      uvec4 u3 = texelFetch(uA, ivec2(k * 4 + 3, m), 0);
      vec4 A0 = h2lo(u0); vec4 A1 = h2hi(u0); vec4 A2 = h2lo(u1); vec4 A3 = h2hi(u1);
      vec4 A4 = h2lo(u2); vec4 A5 = h2hi(u2); vec4 A6 = h2lo(u3); vec4 A7 = h2hi(u3);
      float sa0 = dot(A0 + A1 + A2 + A3, vec4(1.0));
      float sa1 = dot(A4 + A5 + A6 + A7, vec4(1.0));
      uint b0 = uint(2 * (kb & 1));
${n.join(`
`)}
    }
    acc += dd * P;
  }
  o = acc;
}`}var Ap=new Map;function wc(t){let e=`${t.split}`,n=Ap.get(e);return n||Ap.set(e,n=my(t)),n}var xc=`${j}${Op}
uniform usampler2D uIds;
uniform sampler2D uW;
uniform sampler2D uHigh;
uniform sampler2D uS;
uniform usampler2D uSub;
uniform int uKb;
uniform int uH;
uniform int uCol0;
uniform int uCols;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int id = int(texelFetch(uIds, ivec2(0, y), 0).x);
  int g = id >> 2;
  int r = id & 3;
  int col = g / uH;
  int lc = col - uCol0;
  if (lc < 0 || lc >= uCols) discard;
  int gr = g - col * uH;
  int c = 4 * x;
  int k = c >> 5;
  int t = (c & 31) >> 2;
  int sb = c >> 8;
  vec4 lo = floor(texelFetch(uW, ivec2(lc * uKb * 256 + k * 32 + r * 8 + t, gr), 0).wzyx * 15.0 + 0.5);
  vec4 h0, h1;
  q6High(texelFetch(uHigh, ivec2(lc * uKb * 128 + k * 16 + r * 4 + (t & 3), gr), 0), h0, h1);
  vec4 q = lo + 16.0 * (t < 4 ? h0 : h1);
  int i = c >> 4;
  float sc = sc8w(comp(texelFetch(uSub, ivec2((lc * uKb + sb) * 4 + r, gr), 0), (i & 15) >> 2), uint(i & 3));
  float d = comp(texelFetch(uS, ivec2(lc * uKb + sb, gr), 0), r);
  o = (d * sc) * (q - 32.0);
}`,vc=`${j}${mc}
uniform usampler2D uIds;
uniform usampler2D uW;
uniform sampler2D uS;
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int id = int(texelFetch(uIds, ivec2(0, y), 0).x);
  int g = id >> 2;
  int r = id & 3;
  int col = g / uH;
  int gr = g - col * uH;
  int c = 4 * x;
  int sb = c >> 8;
  int n = (c >> 7) & 1;
  int grp = (c >> 5) & 3;
  int w = (c & 31) >> 2;
  int t0 = col * uRowTexels + (sb * 4 + r) * 13;
  // ql uint 16n + w (groups 0, 2) or 16n + 8 + w (1, 3); qh uint 32 + 8n + w.
  int qi = 16 * n + 8 * (grp & 1) + w;
  uint q = comp(texelFetch(uW, ivec2(t0 + (qi >> 2), gr), 0), qi & 3);
  int hi = 32 + 8 * n + w;
  uint h = comp(texelFetch(uW, ivec2(t0 + (hi >> 2), gr), 0), hi & 3);
  uvec4 lo = ((uvec4(q) >> BYTE_SHIFT) >> uint(4 * (grp >> 1))) & 15u;
  uvec4 hb = ((uvec4(h) >> BYTE_SHIFT) >> uint(2 * grp)) & 3u;
  int k = 8 * n + (w >> 2) + 2 * grp;
  float sc = sc8w(comp(texelFetch(uW, ivec2(t0 + 12, gr), 0), k >> 2), uint(k & 3));
  float d = comp(texelFetch(uS, ivec2(col * uKb + sb, gr), 0), r);
  o = (d * sc) * (vec4(lo | (hb << 4u)) - 32.0);
}`,yc=`${j}${mc}
uniform usampler2D uIds;
uniform usampler2D uW;
uniform sampler2D uS;
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
out vec4 o;
int q6Pos(int r, int j) {
  if (j == 12) return r;
  int slot = j >= 8 ? 2 : (j >> 1) & 1;
  int n = j >= 8 ? (j - 8) >> 1 : j >> 2;
  return 4 + (2 * n + (j & 1)) * 12 + r * 3 + slot;
}
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int id = int(texelFetch(uIds, ivec2(0, y), 0).x);
  int g = id >> 2;
  int r = id & 3;
  int col = g / uH;
  int gr = g - col * uH;
  int c = 4 * x;
  int sb = c >> 8;
  int n = (c >> 7) & 1;
  int grp = (c >> 5) & 3;
  int w = (c & 31) >> 2;
  int t0 = col * uRowTexels + sb * 52;
  // ql uint 16n + w (groups 0, 2) or 16n + 8 + w (1, 3); qh uint 32 + 8n + w.
  int qi = 16 * n + 8 * (grp & 1) + w;
  uint q = comp(texelFetch(uW, ivec2(t0 + q6Pos(r, qi >> 2), gr), 0), qi & 3);
  int hi = 32 + 8 * n + w;
  uint h = comp(texelFetch(uW, ivec2(t0 + q6Pos(r, hi >> 2), gr), 0), hi & 3);
  uvec4 lo = ((uvec4(q) >> BYTE_SHIFT) >> uint(4 * (grp >> 1))) & 15u;
  uvec4 hb = ((uvec4(h) >> BYTE_SHIFT) >> uint(2 * grp)) & 3u;
  int k = 8 * n + (w >> 2) + 2 * grp;
  float sc = sc8w(comp(texelFetch(uW, ivec2(t0 + r, gr), 0), k >> 2), uint(k & 3));
  float d = comp(texelFetch(uS, ivec2(col * uKb + sb, gr), 0), r);
  o = (d * sc) * (vec4(lo | (hb << 4u)) - 32.0);
}`,bc=`${j}
uniform usampler2D uNative;
uniform int uX0;
uniform int uY0;
out uvec4 o;
void main() {
  ivec2 p = ivec2(gl_FragCoord.xy) - ivec2(uX0, uY0);
  int sb = p.x / 52;
  int pos = p.x - sb * 52;
  int src = pos * 13 + 12;
  if (pos >= 4) {
    int k = pos - 4;
    int q = k / 12;
    int r = (k - q * 12) / 3;
    int slot = k - q * 12 - r * 3;
    int n = q >> 1;
    int hw = q & 1;
    src = r * 13 + (slot == 2 ? 8 + 2 * n + hw : 4 * n + hw + 2 * slot);
  }
  o = texelFetch(uNative, ivec2(sb * 52 + src, p.y), 0);
}`,kc=`${j}${qp}
uniform usampler2D uIds;
uniform usampler2D uW;
uniform sampler2D uS;
uniform int uKb;
uniform int uH;
uniform int uRowTexels;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int id = int(texelFetch(uIds, ivec2(0, y), 0).x);
  int g = id >> 2;
  int r = id & 3;
  int col = g / uH;
  int gr = g - col * uH;
  int c = 4 * x;
  int sb = c >> 8;
  int n = (c >> 7) & 1;
  int grp = (c >> 5) & 3;
  int w = (c & 31) >> 2;
  int t0 = col * uRowTexels + (sb * 4 + r) * 52;
  vec4 lo, hi, h0, h1, h2, h3;
  nibbles(vec4(texelFetch(uW, ivec2(t0 + 16 * n + w + (grp & 1) * 8, gr), 0)), lo, hi);
  pairs(vec4(texelFetch(uW, ivec2(t0 + 32 + 8 * n + w, gr), 0)), h0, h1, h2, h3);
  vec4 low = grp < 2 ? lo : hi;
  vec4 high = grp == 0 ? h0 : grp == 1 ? h1 : grp == 2 ? h2 : h3;
  int k = 8 * n + (w >> 2) + 2 * grp;
  float sc = sc8(float(comp(texelFetch(uW, ivec2(t0 + 48 + (k >> 2), gr), 0), k & 3)));
  float d = comp(texelFetch(uS, ivec2(col * uKb + sb, gr), 0), r);
  o = (d * sc) * (low + 16.0 * high - 32.0);
}`,ms=we(_v),_c=we($v),$c=we(Fv),Sc=we(Rv),Ac=we(Pv),Ei=we(qv),Ec=we(Nv),Tc=we(Ov),Mc=we(Bv),Fc=we(Iv),ho=we(Lv),Rc=we(zv),Cc=we(Kv),gs=we(ry),Pc=we(ay),qc=we(uy),Nc=we(py),Oc=we(Gv),fo=we(jv),ti=we(Wv),po=we(Hv),mo=we(Qv),Bc=we(Vv),go=we(Uv),wo=we(Xv),ws=we(Yv),Dc=we(Jv),xo=we(Zv),vo=we(ey),xs=we(ty),vs=we(ny),Ti=we(iy),ys=we(sy),Ep=new Map;function Ic(t,e){let n=Ep.get(t);n||(n=new Map,Ep.set(t,n));let i=e.join(","),s=n.get(i);return s===void 0&&(s=Dv(t,e),n.set(i,s)),s}var Tp=new Map;function Mi(t,e){let n=Tp.get(t);n||(n=new Map,Tp.set(t,n));let i=n.get(e);return i===void 0&&(i=t.replace("uniform int uSplitIn;",`const int uSplitIn = ${e};`),n.set(e,i)),i}var Lc=we(Sv),zc=we(Av),Mp=new Map;function Kc(t){let e=Mp.get(t);if(e===void 0){if(e=t.replace("uniform sampler2D uS;","uniform usampler2D uS;").replace("uniform usampler2D uZ;","").split("vec4 d = texelFetch(uS, ivec2(sx + kb, gr), 0);").join("uvec4 sz = texelFetch(uS, ivec2(sx + kb, gr), 0); vec4 d = h2lo(sz);").split("vec4 z = vec4(texelFetch(uZ, ivec2(sx + kb, gr), 0));").join("vec4 z = h2hi(sz);").split("float d = comp(texelFetch(uS, ivec2(col * uKb + kb, gr), 0), r);").join("uvec4 sz = texelFetch(uS, ivec2(col * uKb + kb, gr), 0); float d = comp(h2lo(sz), r);").split("float(comp(texelFetch(uZ, ivec2(col * uKb + kb, gr), 0), r))").join("comp(h2hi(sz), r)"),e.includes("uZ"))throw new Error("A kernel reads zero points in a way withPackedScales doesn't know.");Mp.set(t,e)}return e}var Gc=we(Ev),jc=we(Tv),Fp=new Map;function Uc(t,e){let n=Fp.get(t);n||(n=new Map,Fp.set(t,n));let i=e.join(","),s=n.get(i);if(s===void 0){s=t;for(let r of e)s=s.replace(`uniform usampler2D ${r};`,`uniform usampler2D ${r};
uniform usampler2D ${r}_B;`).split(`pf(${r},`).join(`pfq(${r}, ${r}_B,`);n.set(i,s)}return s}var Rp=new Map;function Wc(t,e){let n=Rp.get(t);n||(n=new Map,Rp.set(t,n));let i=n.get(e);return i===void 0&&(i=t.replace("uniform int uPairSplit;",`const int uPairSplit = ${e};`),n.set(e,i)),i}var Hc=we(cy),Qc=we(ly),Vc=we(hy),Xc=we(fy),Yc=we(Cv),Bp=`
vec4 q6bytes(sampler2D s,ivec2 p){return floor(255.0*texelFetch(s,p,0)+0.5);}
float q6scale(vec4 b){float s=dot(floor(b/64.0),vec4(1.0,4.0,16.0,64.0));return s>=128.0?s-256.0:s;}
vec4 q6values(vec4 b){return b-64.0*floor(b/64.0)-32.0;}`;function Jc(t){let e=[];for(let n=0;n<4;n++)e.push(`uvec4 a${n}=texelFetch(uA,ivec2(${t.prescaled?"uAOff + ":""}q*4+${n},${t.prescaled?"uRowA0 + m":"m"}),0);vec4 A${2*n}=h2lo(a${n}),A${2*n+1}=h2hi(a${n});`);e.push("vec4 d=texelFetch(uS,ivec2(col*uKb+(q>>3),gr),0);");for(let n=0;n<4;n++){e.push(`{ int t=wx+((q>>3)*4+${n})*64+(q&7)*8;`);for(let i=0;i<2;i++){e.push(`{ vec4 B=q6bytes(uW,ivec2(t+${i*4},gr));float sc=q6scale(B);`);let s=Array.from({length:4},(r,o)=>`dot(${o===0?"q6values(B)":`q6bytes(uW,ivec2(t+${i*4+o},gr))-32.0`},A${i*4+o})`);e.push(`acc.${"xyzw"[n]} += d.${"xyzw"[n]} * sc * (${s.join("+")}); }`)}e.push("}")}return`${j}${Bp}
uniform usampler2D uA;
uniform sampler2D uW;
uniform sampler2D uS;
uniform int uKb,uH,uRowTexels,uG,uOutW,uLogitRows;
${t.split?uo:""}
${t.prescaled?`${ln}
uniform int uAOff,uRowA0;`:""}
out vec4 o;
void main(){int x=int(gl_FragCoord.x),y=int(gl_FragCoord.y),m=y/uLogitRows;y-=m*uLogitRows;
${t.split?co:lo}
int g=y*uOutW+x;if(g>=uG){o=vec4(0);return;}int col=g/uH,gr=g-col*uH,wx=col*uRowTexels;
vec4 acc=vec4(0);for(int q=sb0*8;q<sb1*8;q++){
${e.join(`
`)}
}o=${t.prescaled?"acc*(rmsScale(uRowA0+m)*32.0)":"acc"};}`}var Zc=`${j}
uniform usampler2D uIds;
uniform usampler2D uW;
uniform sampler2D uS;
uniform int uKb,uH,uRowTexels;
out vec4 o;
void main(){int x=int(gl_FragCoord.x),y=int(gl_FragCoord.y),id=int(texelFetch(uIds,ivec2(0,y),0).x);
int g=id>>2,r=id&3,col=g/uH,gr=g-col*uH,sb=x>>6,q=x&63;
uvec4 t=texelFetch(uW,ivec2(col*uRowTexels+sb*64+(q>>3)*8+((q>>2)&1)*4+r,gr),0);
uvec4 shifts=uvec4(0u,8u,16u,24u);
uvec4 b=(uvec4(comp(t,q&3))>>shifts)&255u;
uvec4 s=((uvec4(t.x)>>shifts)>>6u)&3u;
float sc=float(s.x+4u*s.y+16u*s.z+64u*s.w);
sc=sc>=128.0?sc-256.0:sc;
vec4 quant=vec4((q&3)==0?b&63u:b)-32.0;
float d=comp(texelFetch(uS,ivec2(col*uKb+sb,gr),0),r);o=(d*sc)*quant;}`,el=`${j}${Bp}
uniform usampler2D uIds;
uniform sampler2D uW;
uniform sampler2D uS;
uniform int uKb,uH,uRowTexels;
out vec4 o;
void main(){int x=int(gl_FragCoord.x),y=int(gl_FragCoord.y),id=int(texelFetch(uIds,ivec2(0,y),0).x);
int g=id>>2,r=id&3,col=g/uH,gr=g-col*uH,sb=x>>6,q=x&63,base=col*uRowTexels+(sb*4+r)*64;
vec4 quant=q6values(q6bytes(uW,ivec2(base+q,gr)));
float scale=q6scale(q6bytes(uW,ivec2(base+(q&~3),gr)));
float d=comp(texelFetch(uS,ivec2(col*uKb+sb,gr),0),r);o=(d*scale)*quant;}`;var _l={};xu(_l,{F32_TO_H2:()=>il,LATENT_GATE:()=>bl,PER_LAYER_ADD:()=>yo,PER_LAYER_GATE:()=>pl,RAON_CODE:()=>Ny,RDA_RANK:()=>bo,STREAMS_REPEAT:()=>nl,STREAM_AGGREGATE:()=>al,STREAM_INPUT:()=>ol,STREAM_MIX:()=>ul,STREAM_PARTS:()=>ni,STREAM_SUM:()=>cl,STREAM_SUM_H2:()=>hl,STREAM_SUM_SQUARES:()=>ll,latentKeys:()=>yl,latentNorm:()=>vl,latentQuery:()=>kl,latentValue:()=>Eo,perLayerInputs:()=>fl,rdaChunkState:()=>Ao,rdaCum:()=>xl,rdaDecay:()=>ko,rdaDelta:()=>_o,rdaDeltaFused:()=>ml,rdaGates:()=>dl,rdaGram:()=>So,rdaNorm:()=>$o,rdaQO:()=>$s,rdaState:()=>wl,rdaStateFused:()=>gl,rdaUW:()=>_s,streamCoefficients:()=>sl,streamH2:()=>rl});function He(t){let e=new Map;return Object.assign((...i)=>{let s=JSON.stringify(i),r=e.get(s);return r===void 0&&e.set(s,r=t(...i)),r},{source:t.toString()})}var Dp=`
uniform sampler2D uR;
uniform int uROff;
uniform int uTexels;
uniform int uParts;
uniform float uEps;
float rmsScale(int m) {
  vec4 s = vec4(0.0);
  for (int p = 0; p < 64/* RMS_REDUCTION */; p++)
    s += texelFetch(uR, ivec2(uROff + p, m), 0);
  return inversesqrt(dot(s, vec4(1.0)) / float(uTexels * 4) + uEps);
}
`,bs="vec4 sigmoid4(vec4 x) { return 1.0 / (1.0 + exp(-x)); }",nl=`${j}
uniform sampler2D uX;
uniform int uT;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  o = texelFetch(uX, ivec2(x - (x / uT) * uT, int(gl_FragCoord.y)), 0);
}`,il=`${j}
uniform sampler2D uX;
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  o = packH2(texelFetch(uX, ivec2(2 * x, m), 0), texelFetch(uX, ivec2(2 * x + 1, m), 0));
}`;function gy(t){return`${j}
uniform usampler2D uMix;
uniform sampler2D uBase;
uniform sampler2D uChart;
${t?`uniform usampler2D uFlat;
uniform int uT;
uniform float uEps;
uniform float uPrescale;`:""}
out vec4 o;
${bs}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
${t?`  int g0 = 2 * uT;
  if (x >= 6) {
    vec4 g = vec4(0.0);
    for (int p = 0; p < ${ni}; p++) g += uintBitsToFloat(texelFetch(uFlat, ivec2(g0 + 3 * p + x - 6, m), 0));
    o = g;
    return;
  }
  // The streams' sum of squares: s0\xB7s0 + s1\xB7s1 + s2\xB7s2 + s3\xB7s3.
  float ss = 0.0;
  for (int p = 0; p < ${ni}; p++) {
    vec4 a = uintBitsToFloat(texelFetch(uFlat, ivec2(g0 + 3 * p, m), 0));
    vec4 b = uintBitsToFloat(texelFetch(uFlat, ivec2(g0 + 3 * p + 1, m), 0));
    vec4 c = uintBitsToFloat(texelFetch(uFlat, ivec2(g0 + 3 * p + 2, m), 0));
    ss += a.x + b.x + b.w + c.y;
  }
  float scale = inversesqrt(ss / float(16 * uT) + uEps) / uPrescale;`:"  float scale = 1.0;"}
  vec4 m0 = pf(uMix, 0, m) * scale + texelFetch(uBase, ivec2(0, 0), 0);
  vec4 m1 = pf(uMix, 1, m) * scale + texelFetch(uBase, ivec2(1, 0), 0);
  o = sigmoid4(x == 0 ? m0 : m1);
  if (x < 2) return;
  vec4 m2 = pf(uMix, 2, m) * scale + texelFetch(uBase, ivec2(2, 0), 0);
  vec4 m3 = pf(uMix, 3, m) * scale + texelFetch(uBase, ivec2(3, 0), 0);
  vec4 m4 = pf(uMix, 4, m) * scale + texelFetch(uBase, ivec2(4, 0), 0);
  float rho = 0.0;
  vec4 mine = vec4(0.0);
  for (int s = 0; s < 4; s++) {
    vec4 e = vec4(0.0);
    for (int d = 0; d < 4; d++) {
      int j = d + 4 * s;
      float acc = dot(texelFetch(uChart, ivec2(0, j), 0), m0) + dot(texelFetch(uChart, ivec2(1, j), 0), m1)
        + dot(texelFetch(uChart, ivec2(2, j), 0), m2) + dot(texelFetch(uChart, ivec2(3, j), 0), m3)
        + dot(texelFetch(uChart, ivec2(4, j), 0), m4);
      e += acc * vec4(equal(ivec4(d), ivec4(0, 1, 2, 3)));
    }
    vec4 er = e * texelFetch(uChart, ivec2(s, 16), 0);
    rho = max(rho, max(max(er.x, er.y), max(er.z, er.w)));
    if (s == x - 2) mine = e;
  }
  o = mine / (1.0 + rho) + texelFetch(uChart, ivec2(x - 2, 17), 0);
}`}var sl=He(gy),ni=16;function wy(t){return`${j}
uniform sampler2D uS;
uniform float uScale;
uniform int uT;
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = 2 * uT;
  if (x < h) {
    o = packH2(texelFetch(uS, ivec2(2 * x, m), 0) * uScale, texelFetch(uS, ivec2(2 * x + 1, m), 0) * uScale);
    return;
  }
  int p = (x - h) / 3;
  int t = (x - h) - 3 * p;
  vec4 g0 = vec4(0.0);
  vec4 g1 = vec4(0.0);
  vec4 g2 = vec4(0.0);
  // A constant bound, so the loop unrolls and the reads go out together.
  for (int k = 0; k < ${t}; k++) {
    int i = p * ${t} + k;
    float w = i < uT ? 1.0 : 0.0;
    i = min(i, uT - 1);
    vec4 a = texelFetch(uS, ivec2(i, m), 0);
    vec4 b = texelFetch(uS, ivec2(uT + i, m), 0);
    vec4 c = texelFetch(uS, ivec2(2 * uT + i, m), 0);
    vec4 d = texelFetch(uS, ivec2(3 * uT + i, m), 0);
    g0 += w * vec4(dot(a, a), dot(a, b), dot(a, c), dot(a, d));
    g1 += w * vec4(dot(b, b), dot(b, c), dot(b, d), dot(c, c));
    g2 += w * vec4(dot(c, d), dot(d, d), 0.0, 0.0);
  }
  o = floatBitsToUint(t == 0 ? g0 : t == 1 ? g1 : g2);
}`}var rl=He(wy),ol=`${j}
uniform sampler2D uS;
uniform sampler2D uCoef;
uniform sampler2D uNorm;
uniform int uT;
uniform float uEps;
out uvec4 o;
vec4 sum(vec4 pre, int x, int m) {
  return pre.x * texelFetch(uS, ivec2(x, m), 0) + pre.y * texelFetch(uS, ivec2(uT + x, m), 0)
    + pre.z * texelFetch(uS, ivec2(2 * uT + x, m), 0) + pre.w * texelFetch(uS, ivec2(3 * uT + x, m), 0);
}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 pre = texelFetch(uCoef, ivec2(0, m), 0);
  vec4 g0 = texelFetch(uCoef, ivec2(6, m), 0);
  vec4 g1 = texelFetch(uCoef, ivec2(7, m), 0);
  vec4 g2 = texelFetch(uCoef, ivec2(8, m), 0);
  float q = pre.x * pre.x * g0.x + pre.y * pre.y * g1.x + pre.z * pre.z * g1.w + pre.w * pre.w * g2.y
    + 2.0 * (pre.x * pre.y * g0.y + pre.x * pre.z * g0.z + pre.x * pre.w * g0.w
      + pre.y * pre.z * g1.y + pre.y * pre.w * g1.z + pre.z * pre.w * g2.x);
  float inv = inversesqrt(max(q, 0.0) / float(4 * uT) + uEps);
  o = packH2(
    sum(pre, 2 * x, m) * inv * texelFetch(uNorm, ivec2(2 * x, 0), 0),
    sum(pre, 2 * x + 1, m) * inv * texelFetch(uNorm, ivec2(2 * x + 1, 0), 0));
}`,al=`${j}
uniform sampler2D uS;
uniform sampler2D uCoef;
uniform int uT;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 pre = texelFetch(uCoef, ivec2(0, m), 0);
  o = pre.x * texelFetch(uS, ivec2(x, m), 0) + pre.y * texelFetch(uS, ivec2(uT + x, m), 0)
    + pre.z * texelFetch(uS, ivec2(2 * uT + x, m), 0) + pre.w * texelFetch(uS, ivec2(3 * uT + x, m), 0);
}`,ul=`${j}
uniform sampler2D uS;
uniform usampler2D uY;
uniform sampler2D uCoef;
uniform int uT;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int dst = x / uT;
  int c = x - dst * uT;
  vec4 acc = comp(texelFetch(uCoef, ivec2(1, m), 0), dst) * pf(uY, c, m);
  acc += comp(texelFetch(uCoef, ivec2(2, m), 0), dst) * texelFetch(uS, ivec2(c, m), 0);
  acc += comp(texelFetch(uCoef, ivec2(3, m), 0), dst) * texelFetch(uS, ivec2(uT + c, m), 0);
  acc += comp(texelFetch(uCoef, ivec2(4, m), 0), dst) * texelFetch(uS, ivec2(2 * uT + c, m), 0);
  acc += comp(texelFetch(uCoef, ivec2(5, m), 0), dst) * texelFetch(uS, ivec2(3 * uT + c, m), 0);
  o = acc;
}`,cl=`${j}
uniform sampler2D uS;
uniform int uT;
uniform float uScale;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  o = (texelFetch(uS, ivec2(x, m), 0) + texelFetch(uS, ivec2(uT + x, m), 0)
    + texelFetch(uS, ivec2(2 * uT + x, m), 0) + texelFetch(uS, ivec2(3 * uT + x, m), 0)) * uScale;
}`,ll=`${j}
uniform sampler2D uS;
uniform int uT;
uniform float uScale;
uniform int uTexels;
uniform int uChunk;
uniform int uBase;
out vec4 o;
void main() {
  int p = int(gl_FragCoord.x) - uBase;
  int m = int(gl_FragCoord.y);
  int i0 = p * uChunk;
  int i1 = min(uTexels, i0 + uChunk);
  vec4 s = vec4(0.0);
  for (int i = i0; i < i1; i++) {
    vec4 v = (texelFetch(uS, ivec2(i, m), 0) + texelFetch(uS, ivec2(uT + i, m), 0)
      + texelFetch(uS, ivec2(2 * uT + i, m), 0) + texelFetch(uS, ivec2(3 * uT + i, m), 0)) * uScale;
    s += v * v;
  }
  o = s;
}`,hl=`${j}
uniform sampler2D uS;
uniform int uT;
out uvec4 o;
vec4 sum(int x, int m) {
  return texelFetch(uS, ivec2(x, m), 0) + texelFetch(uS, ivec2(uT + x, m), 0)
    + texelFetch(uS, ivec2(2 * uT + x, m), 0) + texelFetch(uS, ivec2(3 * uT + x, m), 0);
}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  o = packH2(sum(2 * x, m), sum(2 * x + 1, m));
}`;function xy(t){let e=t/4;return`${j}
uniform usampler2D uProj;
uniform sampler2D uTable;
uniform sampler2D uNorm;
uniform float uEps;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int base = (x / ${e}) * ${e};
  vec4 s = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 v = pf(uProj, base + i, m);
    s += v * v;
  }
  float inv = inversesqrt(dot(s, vec4(1.0)) / ${t}.0 + uEps);
  o = (pf(uProj, x, m) * inv * texelFetch(uNorm, ivec2(x - base, 0), 0)
    + ${Math.sqrt(t).toFixed(9)} * texelFetch(uTable, ivec2(x, m), 0)) * ${Math.SQRT1_2.toFixed(9)};
}`}var fl=He(xy),pl=`${j}
uniform usampler2D uG;
uniform sampler2D uInputs;
uniform int uOff;
out uvec4 o;
/* gelu's tanh form: x \xB7 sigmoid(2 \xB7 \u221A(2/\u03C0) \xB7 (x + 0.044715 x\xB3)). */
vec4 gelu(vec4 x) { return x / (1.0 + exp(-1.5957691216 * (x + 0.044715 * x * x * x))); }
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  o = packH2(
    gelu(pf(uG, 2 * x, m)) * texelFetch(uInputs, ivec2(uOff + 2 * x, m), 0),
    gelu(pf(uG, 2 * x + 1, m)) * texelFetch(uInputs, ivec2(uOff + 2 * x + 1, m), 0));
}`,yo=`${j}${Dp}
uniform sampler2D uS;
uniform usampler2D uY;
uniform sampler2D uNorm;
uniform int uT;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int c = x - (x / uT) * uT;
  o = texelFetch(uS, ivec2(x, m), 0) + pf(uY, c, m) * rmsScale(m) * texelFetch(uNorm, ivec2(c, 0), 0);
}`;function vy(t,e){return`${j}
uniform usampler2D uBA;
uniform int uBAx;
out vec4 o;
${bs}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  if (x < ${t}) {
    o = sigmoid4(pf(uBA, uBAx + ${e} + x, m));
  } else {
    int i = x - ${t};
    o = sigmoid4(pf(uBA, uBAx + ${e+t} + i, m)) / sigmoid4(pf(uBA, uBAx + ${e} + i, m));
  }
}`}var dl=He(vy),bo=`${j}
uniform usampler2D uBA;
uniform int uBAx;
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  o = packH2(pf(uBA, uBAx + 2 * x, m), pf(uBA, uBAx + 2 * x + 1, m));
}`;function yy(t){return`${j}
uniform usampler2D uFB;
uniform sampler2D uDt;
uniform int uX0;
uniform int uFBx;
uniform float uLower;
out vec4 o;
${bs}
void main() {
  int i = int(gl_FragCoord.x) - uX0;
  int m = int(gl_FragCoord.y);
  vec4 g = uLower * sigmoid4(pf(uFB, uFBx + i, m) + texelFetch(uDt, ivec2(i, 0), 0));
  o = ${t?"exp(g)":"g"};
}`}var ko=He(yy);function by(t){let e=t.keyHeadDim/4,n=t.valueHeadDim/4;if(e!==n)throw new Error("The fused recurrence needs as many key dims as value dims.");let i=(1/Math.sqrt(t.keyHeadDim)).toFixed(9);return`${j}
uniform sampler2D uS;
uniform sampler2D uQKV;
uniform sampler2D uBA;
uniform sampler2D uDecay;
uniform int uK4;
uniform int uH4;
uniform int uBAx;
layout(location = 0) out vec4 oDelta;
layout(location = 1) out vec4 oOut;
layout(location = 2) out vec4 oK;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${n};
  int kb = h * ${e};
  vec4 sq = vec4(0.0);
  vec4 sk = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 v = texelFetch(uQKV, ivec2(kb + i, m), 0);
    sq += v * v;
  }
  for (int i = 0; i < ${e}; i++) {
    vec4 v = texelFetch(uQKV, ivec2(uK4 + kb + i, m), 0);
    sk += v * v;
  }
  // (x / max(|x|, 1e-6), as kernels.ts's linPrep with its floor.)
  float invq = 1.0 / max(sqrt(dot(sq, vec4(1.0))), 1e-6);
  float invk = 1.0 / max(sqrt(dot(sk, vec4(1.0))), 1e-6);
  vec4 kv = vec4(0.0);
  vec4 qs = vec4(0.0);
  float qk = 0.0;
  for (int i = 0; i < ${e}; i++) {
    vec4 q = texelFetch(uQKV, ivec2(kb + i, m), 0) * invq * ${i};
    vec4 k = texelFetch(uQKV, ivec2(uK4 + kb + i, m), 0) * invk;
    vec4 g = texelFetch(uDecay, ivec2(kb + i, m), 0);
    qk += dot(q, k);
    k *= g;
    q *= g;
    int r = 4 * i;
    vec4 s0 = texelFetch(uS, ivec2(x, r), 0);
    vec4 s1 = texelFetch(uS, ivec2(x, r + 1), 0);
    vec4 s2 = texelFetch(uS, ivec2(x, r + 2), 0);
    vec4 s3 = texelFetch(uS, ivec2(x, r + 3), 0);
    kv += s0 * k.x + s1 * k.y + s2 * k.z + s3 * k.w;
    qs += s0 * q.x + s1 * q.y + s2 * q.z + s3 * q.w;
  }
  int g4 = h >> 2;
  float beta = comp(1.0 / (1.0 + exp(-pf(uBA, uBAx + g4, m))), h & 3);
  float write = comp(1.0 / (1.0 + exp(-pf(uBA, uBAx + uH4 + g4, m))), h & 3);
  vec4 v = texelFetch(uQKV, ivec2(2 * uK4 + x, m), 0) * (write / beta);
  vec4 d = beta * (v - kv);
  oDelta = d;
  oOut = qs + qk * d;
  oK = texelFetch(uQKV, ivec2(uK4 + x, m), 0) * invk;
}`}var ml=He(by);function ky(t){let e=t.valueHeadDim/4;return`${j}
uniform sampler2D uS;
uniform sampler2D uK;
uniform sampler2D uDelta;
uniform sampler2D uDecay;
uniform int uRow;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int k = int(gl_FragCoord.y);
  int h = x / ${e};
  int kc = h * ${t.keyHeadDim} + k;
  float decay = comp(texelFetch(uDecay, ivec2(kc >> 2, uRow), 0), kc & 3);
  float kk = comp(texelFetch(uK, ivec2(kc >> 2, uRow), 0), kc & 3);
  o = decay * texelFetch(uS, ivec2(x, k), 0) + kk * texelFetch(uDelta, ivec2(x, uRow), 0);
}`}var gl=He(ky);function _y(t){let e=t.keyHeadDim/4,n=t.valueHeadDim/4,i=t.out==="both"?`layout(location = 0) out vec4 oDelta;
layout(location = 1) out vec4 oOut;`:"out vec4 oResult;",s=t.out==="both"?`oDelta = d;
  oOut = qs + qk * d;`:t.out==="delta"?"oResult = d;":"oResult = qs + qk * d;";return`${j}
uniform sampler2D uS;
uniform sampler2D uQK;
uniform sampler2D uQKV;
uniform sampler2D uG;
uniform int uK4;
uniform int uH4;
${i}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${n};
  int kb = h * ${e};
  vec4 kv = vec4(0.0);
  vec4 qs = vec4(0.0);
  float qk = 0.0;
  for (int i = 0; i < ${e}; i++) {
    vec4 q = texelFetch(uQK, ivec2(kb + i, m), 0);
    vec4 k = texelFetch(uQK, ivec2(uK4 + kb + i, m), 0);
    vec4 g = exp(texelFetch(uG, ivec2(2 * uH4 + kb + i, m), 0));
    qk += dot(q, k);
    k *= g;
    q *= g;
    int r = 4 * i;
    vec4 s0 = texelFetch(uS, ivec2(x, r), 0);
    vec4 s1 = texelFetch(uS, ivec2(x, r + 1), 0);
    vec4 s2 = texelFetch(uS, ivec2(x, r + 2), 0);
    vec4 s3 = texelFetch(uS, ivec2(x, r + 3), 0);
    kv += s0 * k.x + s1 * k.y + s2 * k.z + s3 * k.w;
    qs += s0 * q.x + s1 * q.y + s2 * q.z + s3 * q.w;
  }
  float beta = comp(texelFetch(uG, ivec2(h >> 2, m), 0), h & 3);
  float ratio = comp(texelFetch(uG, ivec2(uH4 + (h >> 2), m), 0), h & 3);
  vec4 v = texelFetch(uQKV, ivec2(2 * uK4 + x, m), 0) * ratio;
  vec4 d = beta * (v - kv);
  ${s}
}`}var _o=He(_y);function $y(t){let e=t.valueHeadDim/4;return`${j}
uniform sampler2D uS;
uniform sampler2D uQK;
uniform sampler2D uDelta;
uniform sampler2D uG;
uniform int uRow;
uniform int uK4;
uniform int uH4;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int k = int(gl_FragCoord.y);
  int h = x / ${e};
  int kc = h * ${t.keyHeadDim} + k;
  float decay = exp(comp(texelFetch(uG, ivec2(2 * uH4 + (kc >> 2), uRow), 0), kc & 3));
  float kk = comp(texelFetch(uQK, ivec2(uK4 + (kc >> 2), uRow), 0), kc & 3);
  o = decay * texelFetch(uS, ivec2(x, k), 0) + kk * texelFetch(uDelta, ivec2(x, uRow), 0);
}`}var wl=He($y);function Sy(t){let e=t/4;return`${j}
uniform sampler2D uO;
uniform usampler2D uIn;
uniform sampler2D uNorm;
uniform int uZ;
uniform float uEps;
out uvec4 o;
vec4 gated(int t, int m, int base, float inv) {
  vec4 z = pf(uIn, uZ + t, m);
  return texelFetch(uO, ivec2(t, m), 0) * inv * texelFetch(uNorm, ivec2(t - base, 0), 0) / (1.0 + exp(-z));
}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int base = ((2 * x) / ${e}) * ${e};
  vec4 s = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 v = texelFetch(uO, ivec2(base + i, m), 0);
    s += v * v;
  }
  float inv = inversesqrt(dot(s, vec4(1.0)) / ${t}.0 + uEps);
  o = packH2(gated(2 * x, m, base, inv), gated(2 * x + 1, m, base, inv));
}`}var $o=He(Sy),ks=t=>`uniform int uFirst;
int chunkStart(int t) { return t < uFirst ? 0 : uFirst + ((t - uFirst) / ${t}) * ${t}; }`;function Ay(t){return`${j}
uniform sampler2D uG;
uniform int uH4;
${ks(t)}
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 s = vec4(0.0);
  for (int r = chunkStart(m); r <= m; r++) s += texelFetch(uG, ivec2(2 * uH4 + x, r), 0);
  o = s;
}`}var xl=He(Ay);function Ey(t){let e=t.keyHeadDim/4,n=t.chunk/4,i=t.out==="both"?`layout(location = 0) out vec4 oA;
layout(location = 1) out vec4 oP;`:"out vec4 oResult;",s=t.out==="both"?`oA = a;
  oP = p;`:t.out==="a"?"oResult = a;":"oResult = p;";return`${j}
uniform sampler2D uQK;
uniform sampler2D uG;
uniform sampler2D uCum;
uniform int uK4;
${ks(t.chunk)}
${i}
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int h = x / ${n};
  int s0 = chunkStart(t) + 4 * (x - h * ${n});
  int kb = h * ${e};
  ivec4 s = ivec4(s0, s0 + 1, s0 + 2, s0 + 3);
  // (Columns past t are masked out below; their rows are read as t's.)
  ivec4 r = min(s, ivec4(t));
  vec4 kk = vec4(0.0);
  vec4 qk = vec4(0.0);
  if (s0 <= t) {
    for (int i = 0; i < ${e}; i++) {
      vec4 q = texelFetch(uQK, ivec2(kb + i, t), 0);
      vec4 k = texelFetch(uQK, ivec2(uK4 + kb + i, t), 0);
      vec4 gt = texelFetch(uCum, ivec2(kb + i, t), 0);
      vec4 k0 = texelFetch(uQK, ivec2(uK4 + kb + i, r.x), 0) * exp(min(gt - texelFetch(uCum, ivec2(kb + i, r.x), 0), 0.0));
      vec4 k1 = texelFetch(uQK, ivec2(uK4 + kb + i, r.y), 0) * exp(min(gt - texelFetch(uCum, ivec2(kb + i, r.y), 0), 0.0));
      vec4 k2 = texelFetch(uQK, ivec2(uK4 + kb + i, r.z), 0) * exp(min(gt - texelFetch(uCum, ivec2(kb + i, r.z), 0), 0.0));
      vec4 k3 = texelFetch(uQK, ivec2(uK4 + kb + i, r.w), 0) * exp(min(gt - texelFetch(uCum, ivec2(kb + i, r.w), 0), 0.0));
      kk += vec4(dot(k, k0), dot(k, k1), dot(k, k2), dot(k, k3));
      qk += vec4(dot(q, k0), dot(q, k1), dot(q, k2), dot(q, k3));
    }
  }
  float beta = comp(texelFetch(uG, ivec2(h >> 2, t), 0), h & 3);
  vec4 a = beta * kk * vec4(lessThan(s, ivec4(t)));
  vec4 p = qk * vec4(lessThanEqual(s, ivec4(t)));
  ${s}
}`}var So=He(Ey);function Ty(t){let e=t.chunk/4,n=(t.out==="w"?t.keyHeadDim:t.valueHeadDim)/4,i=t.out==="both"?`layout(location = 0) out vec4 oU;
layout(location = 1) out vec4 oW;`:"out vec4 oResult;",s=t.out==="both"?`oU = u;
  oW = w;`:t.out==="u"?"oResult = u;":"oResult = w;",r=t.out!=="w",o=t.out!=="u";return`${j}
uniform sampler2D uT;
uniform sampler2D uQK;
uniform sampler2D uQKV;
uniform sampler2D uG;
uniform sampler2D uCum;
uniform int uK4;
uniform int uH4;
${ks(t.chunk)}
${i}
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int h = x / ${n};
  int c0 = chunkStart(t);
  vec4 u = vec4(0.0);
  vec4 w = vec4(0.0);
  for (int s = c0; s <= t; s++) {
    int j = s - c0;
    float tau = comp(texelFetch(uT, ivec2(h * ${e} + (j >> 2), t), 0), j & 3)
      * comp(texelFetch(uG, ivec2(h >> 2, s), 0), h & 3);
    ${r?"u += tau * comp(texelFetch(uG, ivec2(uH4 + (h >> 2), s), 0), h & 3) * texelFetch(uQKV, ivec2(2 * uK4 + x, s), 0);":""}
    ${o?"w += tau * exp(texelFetch(uCum, ivec2(x, s), 0)) * texelFetch(uQK, ivec2(uK4 + x, s), 0);":""}
  }
  ${s}
}`}var _s=He(Ty);function My(t){let e=t.chunk/4,n=(t.out==="q"?t.keyHeadDim:t.valueHeadDim)/4,i=t.out==="both"?`layout(location = 0) out vec4 oI;
layout(location = 1) out vec4 oQ;`:"out vec4 oResult;",s=t.out==="both"?`oI = oi;
  oQ = q;`:t.out==="oi"?"oResult = oi;":"oResult = q;";return`${j}
uniform sampler2D uP;
uniform sampler2D uU;
uniform sampler2D uW;
uniform sampler2D uQK;
uniform sampler2D uCum;
${ks(t.chunk)}
${i}
void main() {
  int x = int(gl_FragCoord.x);
  int t = int(gl_FragCoord.y);
  int h = x / ${n};
  int c0 = chunkStart(t);
  vec4 oi = vec4(0.0);
  vec4 pw = vec4(0.0);
  for (int s = c0; s <= t; s++) {
    int j = s - c0;
    float p = comp(texelFetch(uP, ivec2(h * ${e} + (j >> 2), t), 0), j & 3);
    ${t.out!=="q"?"oi += p * texelFetch(uU, ivec2(x, s), 0);":""}
    ${t.out!=="oi"?"pw += p * texelFetch(uW, ivec2(x, s), 0);":""}
  }
  vec4 q = ${t.out!=="oi"?"exp(texelFetch(uCum, ivec2(x, t), 0)) * texelFetch(uQK, ivec2(x, t), 0) - pw":"vec4(0.0)"};
  ${s}
}`}var $s=He(My);function Fy(t){let e=t.valueHeadDim/4;return`${j}
uniform sampler2D uS;
uniform sampler2D uQK;
uniform sampler2D uDelta;
uniform sampler2D uCum;
uniform int uK4;
uniform int uC0;
uniform int uC1;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int k = int(gl_FragCoord.y);
  int h = x / ${e};
  int kc = h * ${t.keyHeadDim} + k;
  float last = comp(texelFetch(uCum, ivec2(kc >> 2, uC1 - 1), 0), kc & 3);
  vec4 acc = exp(last) * texelFetch(uS, ivec2(x, k), 0);
  for (int s = uC0; s < uC1; s++) {
    float kk = comp(texelFetch(uQK, ivec2(uK4 + (kc >> 2), s), 0), kc & 3);
    acc += exp(last - comp(texelFetch(uCum, ivec2(kc >> 2, s), 0), kc & 3)) * kk * texelFetch(uDelta, ivec2(x, s), 0);
  }
  o = acc;
}`}var Ao=He(Fy);function Ry(t){let e=t/4;return`${j}
uniform usampler2D uIn;
uniform sampler2D uNorm;
uniform float uEps;
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 s = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 v = pf(uIn, i, m);
    s += v * v;
  }
  float inv = inversesqrt(dot(s, vec4(1.0)) / ${t}.0 + uEps);
  o = packH2(
    pf(uIn, 2 * x, m) * inv * texelFetch(uNorm, ivec2(2 * x, 0), 0),
    pf(uIn, 2 * x + 1, m) * inv * texelFetch(uNorm, ivec2(2 * x + 1, 0), 0));
}`}var vl=He(Ry);function Cy(t){let e=t.rank/4,n=(t.rank+t.shared)/8;return`${j}
uniform usampler2D uIn;
uniform sampler2D uNorm;
uniform int uBase;
uniform int uRowOffset;
uniform int uXOff;
uniform float uEps;
out uvec4 o;
void main() {
  int j = int(gl_FragCoord.x) - uXOff;
  int m = int(gl_FragCoord.y) - uRowOffset;
  if (j >= ${n}) j -= ${n};
  vec4 a = pf(uIn, uBase + 2 * j, m);
  vec4 b = pf(uIn, uBase + 2 * j + 1, m);
  if (2 * j < ${e}) {
    vec4 s = vec4(0.0);
    for (int i = 0; i < ${e}; i++) {
      vec4 v = pf(uIn, uBase + i, m);
      s += v * v;
    }
    float inv = inversesqrt(dot(s, vec4(1.0)) / ${t.rank}.0 + uEps);
    a *= inv * texelFetch(uNorm, ivec2(2 * j, 0), 0);
    b *= inv * texelFetch(uNorm, ivec2(2 * j + 1, 0), 0);
  }
  o = packH2(a, b);
}`}var yl=He(Cy),bl=`${j}
uniform usampler2D uIn;
uniform int uBase;
out uvec4 o;
${bs}
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  o = packH2(sigmoid4(pf(uIn, uBase + 2 * x, m)), sigmoid4(pf(uIn, uBase + 2 * x + 1, m)));
}`;function Py(t){let e=(t.keyDim-t.shared)/4,n=(t.rank+t.shared)/4,i=t.rank/4;return`${j}
uniform usampler2D uQ;
uniform sampler2D uKB;
uniform float uScale;
uniform int uQx;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${n};
  int j = x - h * ${n};
  int qb = uQx + h * ${t.keyDim/4};
  if (j >= ${i}) {
    o = pf(uQ, qb + ${e} + j - ${i}, m) * uScale;
    return;
  }
  vec4 acc = vec4(0.0);
  for (int i = 0; i < ${e}; i++) {
    vec4 q = pf(uQ, qb + i, m);
    int wx = h * ${e} + i;
    acc += vec4(
      dot(q, texelFetch(uKB, ivec2(wx, 4 * j), 0)), dot(q, texelFetch(uKB, ivec2(wx, 4 * j + 1), 0)),
      dot(q, texelFetch(uKB, ivec2(wx, 4 * j + 2), 0)), dot(q, texelFetch(uKB, ivec2(wx, 4 * j + 3), 0)));
  }
  o = acc * uScale;
}`}var kl=He(Py);function qy(t){let e=(t.rank+t.shared)/8,n=t.rank/8,i=t.valueDim/8,s=r=>`dot(lo, texelFetch(uVB, ivec2(wx, ${r}), 0)) + dot(hi, texelFetch(uVB, ivec2(wx + 1, ${r}), 0))`;return`${j}
uniform usampler2D uA;
uniform sampler2D uVB;
${t.gate==="h2"?"uniform usampler2D uGate;":`uniform usampler2D uIn;
uniform int uBase;`}
out uvec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int h = x / ${i};
  int v0 = 8 * (x - h * ${i});
  vec4 a = vec4(0.0);
  vec4 b = vec4(0.0);
  for (int i = 0; i < ${n}; i++) {
    uvec4 u = texelFetch(uA, ivec2(h * ${e} + i, m), 0);
    vec4 lo = h2lo(u);
    vec4 hi = h2hi(u);
    int wx = h * ${t.rank/4} + 2 * i;
    a += vec4(${s("v0")}, ${s("v0 + 1")}, ${s("v0 + 2")}, ${s("v0 + 3")});
    b += vec4(${s("v0 + 4")}, ${s("v0 + 5")}, ${s("v0 + 6")}, ${s("v0 + 7")});
  }
  ${t.gate==="h2"?`uvec4 g = texelFetch(uGate, ivec2(x, m), 0);
  o = packH2(a * h2lo(g), b * h2hi(g));`:"o = packH2(a / (1.0 + exp(-pf(uIn, uBase + 2 * x, m))), b / (1.0 + exp(-pf(uIn, uBase + 2 * x + 1, m))));"}
}`}var Eo=He(qy),Ny=[Dp,bs,ks];function Ip(t){let e=Math.min(t.kt,t.segTexels),n=Math.min(e,Math.max(t.chunkTexels,Math.ceil(t.kt/t.maxChunks))),i=Math.ceil(e/n),s=t.segments*i,r=Math.max(1,Math.min(s,Math.floor(t.maxWidth/t.panelW),t.maxPanels||1/0));return{chunkTexels:n,segChunks:i,chunks:s,across:r,width:r*t.panelW,height:Math.ceil(s/r)*t.slice}}var Fi=class{size;ring=[];start=0;counts=new Map;constructor(e=64){this.size=e}stateOf(e){let n=this.counts.get(e);return n?n.generated>0?3:1:0}push(e,n=!1){if(this.size===0)return[];let i=new Map,s=o=>{i.has(o)||i.set(o,this.stateOf(o))};for(let o of e){s(o),this.ring.push({token:o,generated:n});let a=this.counts.get(o)??{all:0,generated:0};if(a.all++,n&&a.generated++,this.counts.set(o,a),this.size>0&&this.ring.length-this.start>this.size){let u=this.ring[this.start++];s(u.token);let c=this.counts.get(u.token);c.all--,u.generated&&c.generated--,c.all===0&&this.counts.delete(u.token)}}this.start>4096&&(this.ring.splice(0,this.start),this.start=0);let r=[];for(let[o,a]of i){let u=this.stateOf(o);u!==a&&r.push([o,u])}return r}ahead(e){if(this.size===0||e.length===0)return[];let n=e.length+1,i=new Map,s=c=>{let h=i.get(c);if(!h){let l=this.counts.get(c);h={all:l?.all??0,generated:l?.generated??0},i.set(c,h)}return h},r=this.ring.length-this.start,o=0,a=new Map,u=[];for(let c=0;c<e.length;c++){let h=c+1,l=[e[c]],f=s(e[c]);if(f.all++,f.generated++,this.size>0&&r+c+1-o>this.size){let p=o<r?this.ring[this.start+o]:{token:e[o-r],generated:!0};o++;let d=s(p.token);d.all--,p.generated&&d.generated--,l.push(p.token)}for(let p of l){let d=s(p),m=d.all===0?0:d.generated>0?3:1,g=a.get(p);if(m!==(g?g[1]:this.stateOf(p))&&(g&&(g[3]=h,a.delete(p)),m!==this.stateOf(p))){let w=[p,m,h,n];u.push(w),a.set(p,w)}}}return u}entries(){return[...this.counts.keys()].map(e=>[e,this.stateOf(e)])}counted(){return[...this.counts].map(([e,n])=>[e,n.all])}};function $l(t,e,n,i=!1){if(n<=1)return t;i&&(t=t.replace("vec4 q6bytes(",`vec4 weightTexel(ivec2 p,int level);
vec4 q6bytes(`).replace("texelFetch(s,p,0)","weightTexel(p,0)"));let s=Array.from({length:n-1},(a,u)=>`uniform highp ${i?"sampler2D":"usampler2D"} uWP${u+1};`).join(`
`),r=Array.from({length:n-1},(a,u)=>`if (p.y < ${(u+1)*e}) return texelFetch(${u?`uWP${u}`:"uW"}, p - ivec2(0, ${u*e}), level);`).join(`
`),o=`
${s}
${i?"vec4":"uvec4"} weightTexel(ivec2 p, int level) {
${r}
return texelFetch(uWP${n-1}, p - ivec2(0, ${(n-1)*e}), level);
}
`;return t.replaceAll("texelFetch(uW,","weightTexel(").replace(i?"uniform sampler2D uW;":"uniform usampler2D uW;",`${i?"uniform sampler2D uW;":"uniform usampler2D uW;"}${o}`)}function*Sl(t){let e=Math.ceil(t.groups/t.rowsPerColumn);for(let n=0;n<t.planes;n++)for(let i=0;i<t.heights.length;i++)for(let s=0;s<e;s++){let r=s*t.rowsPerColumn+i*t.panelRows,o=Math.min(t.groups,(s+1)*t.rowsPerColumn,r+t.heights[i]);for(let a=r;a<o;){let u=a%t.width,c=Math.min(t.width-u,o-a),h=u===0&&c===t.width?Math.floor((o-a)/t.width):1;yield{panel:i,row0:i*t.panelRows,rect:{x:u,y:n*t.logitRows+Math.floor(a/t.width),width:c,height:h}},a+=c*h}}}var Lp=new Float32Array(1),Oy=new Uint32Array(Lp.buffer);function fn(t){Lp[0]=t;let e=Oy[0],n=e>>>16&32768,i=e>>>23&255,s=e&8388607;if(i===255)return n|31744|(s?512:0);let r=i-127+15;if(r>=31)return n|31744;if(r<=0){if(r<-10)return n;s|=8388608;let u=14-r,c=1<<u-1,h=s&(1<<u)-1,l=s>>>u;return(h>c||h===c&&l&1)&&l++,n|l}let o=r<<10|s>>>13,a=s&8191;return(a>4096||a===4096&&o&1)&&o++,n|o}var Al;function Qe(){if(Al)return Al;let t=new Float32Array(65536);for(let e=0;e<65536;e++){let n=e&32768?-1:1,i=e>>>10&31,s=e&1023;t[e]=i===0?n*s*2**-24:i===31?s?NaN:n*(1/0):n*(1+s/1024)*2**(i-15)}return Al=t,t}function Ot(t){let e=Qe(),n=t.length>>1,i=new Float32Array(n);for(let s=0,r=0;s<n;s++,r+=2)i[s]=e[t[r]|t[r+1]<<8];return i}function Ss(t){let e=t.length>>2;return t.byteOffset%4===0?new Float32Array(t.buffer,t.byteOffset,e).slice():new Float32Array(t.slice(0,e*4).buffer)}var Et=class{ahead;maxBytesAhead;retireConsumed;owned=new WeakMap;released=new WeakSet;reads=[];pending=[];next=0;started=!1;largestRead=0;constructor(e=3,n=24<<20,i=!1){this.ahead=e,this.maxBytesAhead=n,this.retireConsumed=i}add(e){if(this.started)throw new Error("reads must be planned before the first take");this.reads.push(e),this.largestRead=Math.max(this.largestRead,e.length)}fill(){let e=new Set(this.pending.map(i=>i.lease)),n=0;for(let i of e)n+=i.length;for(;this.next<this.reads.length&&this.pending.length<this.ahead;){let i=this.reads[this.next];if(this.pending.length>0&&n+i.length>this.maxBytesAhead)break;let s=[i],r=i.length,o=typeof ArrayBuffer.prototype.transfer=="function"?Math.min(8<<20,this.largestRead):0;if(!i.bytes)for(let l=this.next+1;l<this.reads.length&&this.pending.length+s.length<this.ahead;l++){let f=this.reads[l];if(f.bytes||f.source!==i.source||f.offset!==i.offset+r||r+f.length>o||n+r+f.length>this.maxBytesAhead)break;s.push(f),r+=f.length}this.next+=s.length;let a={length:r,remaining:s.length,borrowed:0,source:i.source},u=i.bytes?Promise.resolve(i.bytes):i.source.read(i.offset,r),c=this.retireConsumed?u.then(l=>(!i.bytes&&l.byteOffset===0&&l.byteLength===r&&l.buffer.byteLength===r&&this.owned.set(l.buffer,a),l)):u,h=0;for(let l of s){let f=h,p=s.length===1?c:c.then(d=>d.subarray(f,f+l.length));p.catch(()=>{}),this.pending.push({key:l.key,promise:p,length:l.length,lease:a}),h+=l.length}n+=r}}async take(e){this.started=!0,this.fill();let n=this.pending.shift();if(!n)throw new Error(`no read planned for ${e}`);if(n.key!==e)throw new Error(`loader took ${e} but ${n.key} was planned next`);if(this.fill(),!this.retireConsumed)return n.promise;let i=await n.promise;return n.lease.remaining--,n.lease.borrowed++,i}release(e){if(!this.retireConsumed||this.released.has(e))return;let n=e.buffer,i=this.owned.get(n);i&&(this.released.add(e),i.borrowed--,!(i.remaining||i.borrowed)&&(this.owned.delete(n),i.source.recycle?i.source.recycle(n):n.transfer?.(0)))}};var By={4:4,6:52,8:8};function Bt(t,e,n,i){if(t%4!==0)throw new Error(`matrix rows (${t}) must be a multiple of 4`);let s=n===6?256:32;if(e%s!==0)throw new Error(`matrix columns (${e}) must be a multiple of ${s}`);let r=e/s;return{N:t,K:e,bits:n,quants:new Uint32Array(t*r*By[n]),scales:new Uint16Array(t*r),zeros:i===!0?new Uint8Array(t*r).fill(8):null,...i==="halves"&&{zeroHalves:new Uint16Array(t*r)}}}function Dy(t){return new Uint8Array(t.quants.buffer,t.quants.byteOffset,t.quants.byteLength)}function As(t,e,n,i){if(t.bits!==i)throw new Error(`expected a ${i}-bit matrix`);if(e<0||e+n>t.N)throw new RangeError(`rows ${e}..${e+n} are outside the matrix`)}function zp(t,e,n,i,s){As(t,e,i,4);let r=performance.now(),o=t.K/32;if(n.length<i*o*18)throw new Error("Q4_0 data is too short");let a=new DataView(n.buffer,n.byteOffset,n.byteLength),u=t.quants,c=t.scales;for(let h=0;h<i;h++){let l=e+h,f=(s?s[h]:h)*o*18,p=(l>>2)*o*4+(l&3),d=p*4;for(let m=0;m<o;m++,f+=18,p+=4,d+=16)c[p]=a.getUint16(f,!0),u[d]=a.getUint32(f+2,!0),u[d+1]=a.getUint32(f+6,!0),u[d+2]=a.getUint32(f+10,!0),u[d+3]=a.getUint32(f+14,!0)}Dt.ggufQ4Ms+=performance.now()-r}function To(t,e,n,i,s){As(t,e,i,4);let r=t.zeroHalves;if(!r)throw new Error("Q4_K rows go into a matrix with fractional zero points");let o=performance.now(),a=Qe(),u=t.K/32,c=t.K/256;if(n.length<i*c*144)throw new Error("Q4_K data is too short");let h=new DataView(n.buffer,n.byteOffset,n.byteLength),l=t.quants,f=t.scales,p=252645135;for(let d=0;d<i;d++){let m=e+d,g=(s?s[d]:d)*c*144,w=(m>>2)*u*4+(m&3);for(let v=0;v<c;v++,g+=144){let x=a[h.getUint16(g,!0)],k=a[h.getUint16(g+2,!0)],y=g+4;for(let b=0;b<8;b+=2,w+=8){let S,$,T,O;b<4?(S=n[y+b]&63,$=n[y+b+4]&63,T=n[y+b+1]&63,O=n[y+b+5]&63):(S=n[y+b+4]&15|n[y+b-4]>>6<<4,$=n[y+b+4]>>4|n[y+b]>>6<<4,T=n[y+b+5]&15|n[y+b-3]>>6<<4,O=n[y+b+5]>>4|n[y+b+1]>>6<<4);let L=g+16+b*16,_=w*4;for(let E=0;E<4;E++){let C=h.getUint32(L+4*E,!0),F=h.getUint32(L+16+4*E,!0);l[_+E]=C&p|(F&p)<<4,l[_+16+E]=C>>>4&p|F&~p}for(let E=0;E<2;E++){let C=x*(E?T:S),F=k*(E?O:$),R=w+4*E,N=fn(C);if(a[N]!==0)f[R]=N,r[R]=fn(F/a[N]);else{for(let P=0;P<4;P++)l[R*4+P]=4294967295;f[R]=fn(-F/15),r[R]=0}}}}}Dt.ggufQ4Ms+=performance.now()-o}function Kp(t,e,n,i,s){As(t,e,i,8);let r=performance.now(),o=t.K/32;if(n.length<i*o*34)throw new Error("Q8_0 data is too short");let a=new DataView(n.buffer,n.byteOffset,n.byteLength),u=t.quants,c=t.scales;for(let h=0;h<i;h++){let l=e+h,f=(s?s[h]:h)*o*34,p=(l>>2)*o*4+(l&3),d=p*8;for(let m=0;m<o;m++,f+=34,p+=4,d+=32){c[p]=a.getUint16(f,!0);for(let g=0;g<8;g++)u[d+g]=a.getUint32(f+2+g*4,!0)}}Dt.ggufQ8Ms+=performance.now()-r}function Gp(t,e,n,i){let s=n/32,r=e*s*4,o=i&&i.length>=r?i.subarray(0,r):new Uint32Array(r),a=t.byteOffset&3?new Uint32Array(t.slice(0,r*4).buffer):new Uint32Array(t.buffer,t.byteOffset,r);for(let u=0;u<e;u++){let c=u*s*4,h=((u>>2)*s*4+(u&3))*4;for(let l=0;l<s;l++,c+=4,h+=16)for(let f=0;f<2;f++){let p=a[c+f],d=a[c+2+f],m=p&252645135|(d&252645135)<<4,g=p>>>4&252645135|d&4042322160,w=m&65535,v=g&65535,x=m>>>16,k=g>>>16;o[h+2*f]=(w|w<<8)&16711935|((v|v<<8)&16711935)<<8,o[h+2*f+1]=(x|x<<8)&16711935|((k|k<<8)&16711935)<<8}}return o}var Iy="AGFzbQEAAAABCAFgBH9/f38AAwIBAAUDAQABBwwCAnE0AAADbWVtAgAKywEByAECBX8DeyAAIQZBACEEAkADQCAEIAJJRQ0BIAEgBEECdiADbEECdCAEQQNxakEEdGohB0EAIQUCQANAIAUgA0lFDQEgBv0ABAAhCSAJ/QwPDw8PDw8PDw8PDw8PDw8P/U4hCiAJQQT9bSELIAcgCiAL/Q0AEAERAhIDEwQUBRUGFgcXIAogC/0NCBgJGQoaCxsMHA0dDh4PH0EE/Wv9UP0LBAAgBkEQaiEGIAdBwABqIQcgBUEBaiEFDAALCyAEQQFqIQQMAAsLCw==";function jp(){let t;try{let e=Uint8Array.from(atob(Iy),n=>n.charCodeAt(0));t=new WebAssembly.Instance(new WebAssembly.Module(e)).exports}catch{return null}return(e,n,i)=>{let s=n*i/2;return t.mem.buffer.byteLength<2*s&&t.mem.grow(Math.ceil((2*s-t.mem.buffer.byteLength)/65536)),new Uint8Array(t.mem.buffer,0,s).set(e.subarray(0,s)),t.q4(0,s,n,i/32),new Uint32Array(t.mem.buffer,s,s/4)}}function Up(t,e,n,i,s){let r=e/32,o=t.byteOffset&3?new Uint32Array(t.slice(0,t.byteLength&-4).buffer):new Uint32Array(t.buffer,t.byteOffset,t.byteLength>>2),a=i*r*4,u=s&&s.length>=a?s.subarray(0,a):new Uint32Array(a);for(let c=0;c<i;c++){let h=(n+c)*r*4,l=((c>>2)*r*4+(c&3))*4;for(let f=0;f<r;f++,h+=4,l+=16)u[l]=o[h],u[l+1]=o[h+1],u[l+2]=o[h+2],u[l+3]=o[h+3]}return new Uint16Array(u.buffer,u.byteOffset,a*2)}function El(t,e,n,i,s){let r=t.K/32,o=Math.ceil(r/2);if(n.length<s*r*2)throw new Error("MatMulNBits scales are too short");if(i&&i.length<s*o)throw new Error("MatMulNBits zero points are too short");let a=t.scales,u=t.zeros;for(let c=0;c<s;c++){let h=e+c,l=c*r*2,f=c*o,p=(h>>2)*r*4+(h&3);for(let d=0;d<r;d++,l+=2,p+=4)a[p]=n[l]|n[l+1]<<8,i&&u&&(u[p]=i[f+(d>>1)]>>((d&1)<<2)&15)}}var Dt={ms:0,ggufQ4Ms:0,ggufQ8Ms:0,ggufQ6Ms:0};function Wp(t,e,n,i){let s=Qe(),r=e*n/256;for(let o=0;o<r;o++){let a=o*210,u=s[t[a+208]|t[a+209]<<8],c=o*256;for(let h=0;h<2;h++,c+=128){let l=a+h*64,f=a+128+h*32,p=a+192+h*8;for(let d=0;d<2;d++){let m=u*(t[p+d]<<24>>24),g=u*(t[p+d+2]<<24>>24),w=u*(t[p+d+4]<<24>>24),v=u*(t[p+d+6]<<24>>24);for(let x=d*16;x<d*16+16;x++){let k=t[f+x],y=t[l+x],b=t[l+x+32];i[c+x]=m*((y&15|(k&3)<<4)-32),i[c+x+32]=g*((b&15|(k>>2&3)<<4)-32),i[c+x+64]=w*((y>>4|(k>>4&3)<<4)-32),i[c+x+96]=v*((b>>4|(k>>6&3)<<4)-32)}}}}}function Hp(t,e,n,i){let s=Qe(),r=e*n/32;for(let o=0;o<r;o++){let a=o*20,u=s[t[a]|t[a+1]<<8],c=s[t[a+2]|t[a+3]<<8],h=o*32;for(let l=0;l<16;l++){let f=t[a+4+l];i[h+l]=(f&15)*u+c,i[h+l+16]=(f>>4)*u+c}}}function Qp(t,e,n,i){let s=Qe(),r=e*n/256;for(let o=0;o<r;o++){let a=o*144,u=s[t[a]|t[a+1]<<8],c=s[t[a+2]|t[a+3]<<8],h=a+4,l=o*256;for(let f=0;f<8;f+=2){let p=a+16+f*16,d,m,g,w;f<4?(d=t[h+f]&63,m=t[h+f+4]&63,g=t[h+f+1]&63,w=t[h+f+5]&63):(d=t[h+f+4]&15|t[h+f-4]>>6<<4,m=t[h+f+4]>>4|t[h+f]>>6<<4,g=t[h+f+5]&15|t[h+f-3]>>6<<4,w=t[h+f+5]>>4|t[h+f+1]>>6<<4);let v=u*d,x=c*m,k=u*g,y=c*w;for(let b=0;b<32;b++)i[l++]=v*(t[p+b]&15)-x;for(let b=0;b<32;b++)i[l++]=k*(t[p+b]>>4)-y}}}function Vp(t,e,n,i){let s=Qe(),r=e*n/32;for(let o=0;o<r;o++){let a=o*34,u=s[t[a]|t[a+1]<<8],c=o*32;for(let h=0;h<32;h++)i[c+h]=u*(t[a+2+h]<<24>>24)}}function Xp(t,e,n,i){let s=Qe(),r=e*n/256,o=(a,u)=>u<4?[t[a+u]&63,t[a+u+4]&63]:[t[a+u+4]&15|t[a+u-4]>>6<<4,t[a+u+4]>>4|t[a+u]>>6<<4];for(let a=0;a<r;a++){let u=a*176,c=s[t[u]|t[u+1]<<8],h=s[t[u+2]|t[u+3]<<8],l=u+4,f=u+16,p=a*256;for(let d=0;d<8;d+=2){let m=u+48+d*16,g=1<<d,w=2<<d,[v,x]=o(l,d),[k,y]=o(l,d+1),b=c*v,S=h*x,$=c*k,T=h*y;for(let O=0;O<32;O++)i[p++]=b*((t[m+O]&15)+(t[f+O]&g?16:0))-S;for(let O=0;O<32;O++)i[p++]=$*((t[m+O]>>4)+(t[f+O]&w?16:0))-T}}}var Ly="AGFzbQEAAAABNQdgAX0Bf2ACe3sBe2AKe3t7e3t7e3t/fwBgAXsBe2AGe3t9fX9/AGACf38Bf2AFf39/f38AAwwLAAECAwMDAwQFBgYFAwEABQcTAwNtZW0CAANxNWsACQNxNDEACgqBDQv2AQEJfyAAvCEBIAFBEHZBgIACcSECIAFBF3ZB/wFxIQMgAUH///8DcSEEIANB/wFGBEAgAkGA+AFyQYAEQQAgBBtyDwsgA0HwAGshBSAFQR9OBEAgAkGA+AFyDwsgBUEATARAIAVBdkgEQCACDwsgBEGAgIAEciEEQQ4gBWshBkEBIAZBAWt0IQcgBEEBIAZ0QQFrcSEIIAQgBnYhCSAIIAdLIAggB0YgCUEBcXFyBEAgCUEBaiEJCyACIAlyDwsgBUEKdCAEQQ12ciEJIARB/z9xIQggCEGAIEsgCEGAIEYgCUEBcXFyBEAgCUEBaiEJCyACIAlyC34BAnsgAP1fIAH98wFEAAAAAAAQYED9FP3wAf38ASECIAAgAP0NCAkKCwwNDg8AAQIDBAUGB/1fIAH98wFEAAAAAAAQYED9FP3wAf38ASEDIAIgA/0NAAECAwQFBgcQERITFBUWF0GAAf0R/bEBQf8A/RH9tgFBgX/9Ef24AQuXAgUBewF9AX8BfQF7IAD94AEgAf3gAf3pASAC/eABIAP94AH96QH96QEgBP3gASAF/eAB/ekBIAb94AEgB/3gAf3pAf3pAf3pASEKIAr9HwAgCv0fAZcgCv0fAiAK/R8Dl5chCyALu0QAAAAAAMBfQKO2EAAhDCAIIAw7AQAgDEECdCoCACENIA1DAAAAAF5FBEAgCf0MAAAAAAAAAAAAAAAAAAAAAP0LBAAgCf0MAAAAAAAAAAAAAAAAAAAAAP0LBBAPCyANu/0UIQ4gCSAAIA4QASABIA4QAf2FASACIA4QASADIA4QAf2FAf1l/QsEACAJIAQgDhABIAUgDhAB/YUBIAYgDhABIAcgDhAB/YUB/WX9CwQQCw0AIAD9iQH9qQH9+wELDQAgAP2JAf2qAf37AQsNACAA/YoB/akB/fsBCw0AIAD9igH9qgH9+wELhgEBAnsgAv0TIQYgA/0TIQcgBiAAEAP95gEgB/3lASAGIAAQBP3mASAH/eUBIAYgABAF/eYBIAf95QEgBiAAEAb95gEgB/3lASAGIAEQA/3mASAH/eUBIAYgARAE/eYBIAf95QEgBiABEAX95gEgB/3lASAGIAEQBv3mASAH/eUBIAQgBRACC2kAIAFBBEkEfyAAIAFqLQAAQT9xIAAgAUEEamotAABBP3FBCHRyBSAAIAFBBGpqLQAAQQ9xIAAgAUEEa2otAABBBnZBBHRyIAAgAUEEamotAABBBHYgACABai0AAEEGdkEEdHJBCHRyCwuoAwUGfwJ9A38EewF/IARBCGwhCgJAA0AgBSADTw0BIAVBAnYgCmxBBGwgBUEDcWohCUEAIQYCQANAIAYgBE8NASAAIAUgBGwgBmpBsAFsaiEIIAgvAQBBAnQqAgAhCyAILwECQQJ0KgIAIQwgCP0ABBAhEiAI/QAEICETQQAhBwJAA0AgB0EETw0BIAhBMGogB0EgbGohDSAN/QAEACEQIA39AAQQIREgB0EBdCEPIAhBBGogDxAIIQ4gEEEP/Q/9TiASIA/9bUEB/Q/9TkEE/Wv9UCARQQ/9D/1OIBMgD/1tQQH9D/1OQQT9a/1QIAsgDkH/AXGzlCAMIA5BCHazlCACIAlBAXRqIAEgCUEFdGoQByAJQQRqIQkgD0EBaiEPIAhBBGogDxAIIQ4gEEEE/W0gEiAP/W1BAf0P/U5BBP1r/VAgEUEE/W0gEyAP/W1BAf0P/U5BBP1r/VAgCyAOQf8BcbOUIAwgDkEIdrOUIAIgCUEBdGogASAJQQV0ahAHIAlBBGohCSAHQQFqIQcMAAsLIAZBAWohBgwACwsgBUEBaiEFDAALCwuaAgIEfwV7AkADQCAFIANPDQEgBUECdiAEbEEEbCAFQQNxaiEIQQAhBgJAA0AgBiAETw0BIAAgBSAEbCAGakEUbGohByAHLwEAQQJ0KgIA/RMhDCAHLwECQQJ0KgIA/RMhDSAH/QAEBCEJIAlBD/0P/U4hCiAJQQT9bSELIAoQAyAM/eYBIA395AEgChAEIAz95gEgDf3kASAKEAUgDP3mASAN/eQBIAoQBiAM/eYBIA395AEgCxADIAz95gEgDf3kASALEAQgDP3mASAN/eQBIAsQBSAM/eYBIA395AEgCxAGIAz95gEgDf3kASACIAhBAXRqIAEgCEEFdGoQAiAIQQRqIQggBkEBaiEGDAALCyAFQQFqIQUMAAsLCw==";function Yp(){let t;try{let i=Uint8Array.from(atob(Ly),s=>s.charCodeAt(0));t=new WebAssembly.Instance(new WebAssembly.Module(i)).exports}catch{return null}let e=65536*4,n=!1;return(i,s,r,o,a)=>{if(r%4||a%4||s.bits!==8)return!1;let u=s.K,c=u/32,h=i==="q5k"?a*u/256*176:a*c*20,l=e+(h+15&-16),f=l+a*u,p=f+a*c*2,d=t.mem;return d.buffer.byteLength<p&&d.grow(Math.ceil((p-d.buffer.byteLength)/65536)),n||(new Float32Array(d.buffer,0,65536).set(Qe()),n=!0),new Uint8Array(d.buffer,e,h).set(o.subarray(0,h)),t[i](e,l,f,a,i==="q5k"?u/256:c),new Int8Array(s.quants.buffer,s.quants.byteOffset+r*u,a*u).set(new Int8Array(d.buffer,l,a*u)),s.scales.set(new Uint16Array(d.buffer,f,a*c),r*c),!0}}function Vt(t,e,n,i,s){As(t,e,i,8);let r=Qe(),o=t.K/32,a=new Int8Array(t.quants.buffer,t.quants.byteOffset,t.quants.byteLength),u=t.scales,c=0,h=0,l=s?.maxError??0;for(let f=0;f<i;f++){let p=e+f,d=f*t.K,m=(p>>2)*o*4+(p&3),g=m*32;for(let w=0;w<o;w++,d+=32,m+=4,g+=128){let v=0;for(let y=0;y<32;y++)v=Math.max(v,Math.abs(n[d+y]));let x=fn(v/127),k=r[x];if(u[m]=x,!(k>0)){for(let y=0;y<32;y++)a[g+y]=0;if(s)for(let y=0;y<32;y++){let b=n[d+y];c+=b*b,h+=b*b,l=Math.max(l,Math.abs(b))}continue}for(let y=0;y<32;y++){let b=(n[d+y]/k+128.5|0)-128;a[g+y]=b>127?127:b<-127?-127:b}if(s)for(let y=0;y<32;y++){let b=n[d+y],S=Math.abs(a[g+y]*k-b);c+=S*S,h+=b*b,l=Math.max(l,S)}}}s&&(s.count+=i*t.K,s.sumSquaredError+=c,s.sumSquared+=h,s.maxError=l)}function Mo(t,e,n,i){let s=performance.now();As(t,e,i,6);let r=t.K/256,o=Dy(t);for(let a=0;a<i;a++){let u=e+a,c=u>>2,h=u&3;for(let l=0;l<r;l++){let f=(a*r+l)*210,p=(c*r+l)*4+h;o.set(n.subarray(f,f+208),p*208),t.scales[p]=n[f+208]|n[f+209]<<8}}Dt.ggufQ6Ms+=performance.now()-s}function Jp(t,e,n,i,s,r){let o=t.K/256,a=new Uint32Array(t.quants.buffer,t.quants.byteOffset,t.quants.byteLength>>2),u=c=>{let h=(c|c>>>4)&16711935;return(h|h>>>8)&65535};for(let c=0;c<n;c++)for(let h=0;h<o;h++)for(let l=0;l<4;l++){let f=(((e+c)*o+h)*4+l)*52,p=((c*o+h)*4+l)*4;for(let d=0;d<4;d++)r[p+d]=a[f+48+d];for(let d=0;d<8;d++){let m=d>>2,g=d&3,w=h*8+d,v=((c*o*8+w)*4+l)*8,x=f+16*m+8*(g&1);for(let S=0;S<8;S++){let $=a[x+S];i[v+S]=u(g<2?$&252645135:$>>>4&252645135)}let k=((c*o*8+w)*4+l)*4,y=f+32+8*m,b=2*g;for(let S=0;S<4;S++)s[k+S]=u(a[y+S]>>>b&50529027|(a[y+4+S]>>>b&50529027)<<2)}}}var zy="AGFzbQEAAAABEAJgAnt7AXtgBn9/f39/fwADAwIAAQUDAQABBw8CA21lbQIABXNwbGl0AAEKuQMCNAAgACAB/Q0AAgQGCAoMDhASFBYYGhweIAAgAf0NAQMFBwkLDQ8RExUXGRsdH0EE/Wv9UAuBAwIKfwR7AkADQCAGIARPDQFBACEHAkADQCAHIAVPDQFBACEIAkADQCAIQQRPDQEgBiAFbCAHakEEbCAIaiEMIAAgDEHQAWxqIQogAyAMQQR0aiAK/QAEwAH9CwQAQQAhCQJAA0AgCUEITw0BIAdBCGwgCWohCyAKIAlBAnZBwABsaiAJQQFxQSBsaiENIA39AAQAIRAgDf0ABBAhESAJQQNxQQJJBEAgEEEP/Q/9TiEQIBFBD/0P/U4hEQUgEEEE/W0hECARQQT9bSERCyABIAYgBWxBCGwgC2pBBGwgCGpBBHRqIBAgERAA/QsEACAKQYABaiAJQQJ2QSBsaiEOIAlBA3FBAXQhD0ED/Q8hEiAO/QAEACAP/W0gEv1OIA79AAQQIA/9bSAS/U5BAv1r/VAhEyACIAYgBWxBCGwgC2pBBGwgCGpBA3RqIBMgExAA/VsDAAAgCUEBaiEJDAALCyAIQQFqIQgMAAsLIAdBAWohBwwACwsgBkEBaiEGDAALCws=";function Zp(){let t;try{let e=Uint8Array.from(atob(zy),n=>n.charCodeAt(0));t=new WebAssembly.Instance(new WebAssembly.Module(e)).exports}catch{return null}return(e,n,i)=>{let s=e.K/256,r=i*s*4*208,o=r+15&-16,a=i*s*512,u=o+a,c=i*s*256,h=u+c,l=i*s*64,f=t.mem;return f.buffer.byteLength<h+l&&f.grow(Math.ceil((h+l-f.buffer.byteLength)/65536)),new Uint8Array(f.buffer,0,r).set(new Uint8Array(e.quants.buffer,e.quants.byteOffset+n*s*4*208,r)),t.split(0,o,u,h,i,s),{low:new Uint16Array(f.buffer,o,a>>1),high:new Uint16Array(f.buffer,u,c>>1),sub:new Uint32Array(f.buffer,h,l>>2)}}}function Tl(t){let e=new Uint16Array(t.length*2),n=i=>{let s=i&252645135;return s=(s|s>>>4)&16711935,(s|s>>>8)&65535};for(let i=0;i<t.length;i+=4){let s=i*2;for(let r=0;r<4;r++)e[s+r]=n(t[i+r]),e[s+4+r]=n(t[i+r]>>>4)}return e}function Mn(t,e,n){let i=n/2,s=e/2,r=new Int32Array(t*e);for(let o=0;o<t;o++)for(let a=0;a<e;a++){let u;a<i?u=a:a<2*i?u=s+a-i:a<s+i?u=a-i:u=a,r[o*e+a]=o*e+u}return r}function ed(t,e){if(t.bits===6)return null;let n=Qe(),i=t.K/32,s=new Float32Array(t.K),r=new Uint8Array(t.quants.buffer,t.quants.byteOffset,t.quants.byteLength);for(let o=0;o<i;o++){let a=(e>>2)*i*4+(e&3)+4*o,u=n[t.scales[a]];if(t.bits===8){for(let h=0;h<32;h++)s[o*32+h]=u*(r[a*32+h]<<24>>24);continue}let c=t.zeroHalves?n[t.zeroHalves[a]]:t.zeros?t.zeros[a]:8;for(let h=0;h<32;h++){let l=t.raw?t.raw[(e*i+o)*16+(h>>1)]>>((h&1)<<2)&15:h<16?r[(a-4*o)*16+o*64+h]&15:r[(a-4*o)*16+o*64+h-16]>>4;s[o*32+h]=u*(l-c)}}return s}var Es="raon1nano",Ml=t=>Number(t.toPrecision(7));function Ky(t){let e=t.metadata,n=(w,v)=>{let x=e.get(`${Es}.${w}`);if(x===void 0&&v!==void 0)return v;if(typeof x!="number")throw new Error(`GGUF: ${Es}.${w} is not a number`);return x},i=w=>{let v=e.get(`${Es}.${w}`);if(!Array.isArray(v))throw new Error(`GGUF: ${Es}.${w} is not a list`);return v.map(Number)},s=n("block_count")-n("nextn_predict_layers",0),r=n("embedding_length"),o=i("attention.head_count").slice(0,s),a=i("attention.head_count_kv").slice(0,s),u=a.map(w=>w===0?"linear_attention":"full_attention"),c=o[u.indexOf("linear_attention")],h=o[u.indexOf("full_attention")];if(c===void 0||h===void 0)throw new Error("GGUF: a Raon-1 nano model has both Raon Delta Attention and MLA layers");if(o.some((w,v)=>w!==(a[v]===0?c:h)))throw new Error("GGUF: layers of one kind with different head counts are not supported");let l=n("attention.kv_lora_rank"),f=n("rope.dimension_count"),p=n("attention.key_length_mla"),d=n("kda.head_dim"),m=t.tensors.get("token_embd.weight");if(!m)throw new Error("GGUF: missing tensor token_embd.weight");let g=w=>{let v=e.get(`tokenizer.ggml.${w}`);return typeof v=="number"?v:-1};return{format:"gguf",hiddenSize:r,intermediateSize:n("feed_forward_length"),numLayers:s,numHeads:h,numKvHeads:1,headDim:l+f,vocabSize:m.dims[1],layerTypes:u,slidingWindow:0,contextLength:n("context_length",8192),ropeThetaFull:1e4,ropeThetaSliding:1e4,ropeDimsFull:0,ropeDimsSliding:0,normEps:Ml(n("attention.layer_norm_rms_epsilon")),convKernel:n("ssm.conv_kernel"),bosTokenId:g("bos_token_id"),eosTokenId:g("eos_token_id"),padTokenId:g("padding_token_id"),attentionGate:!1,attentionScale:1/Math.sqrt(p),linear:{numKeyHeads:c,numValueHeads:c,keyHeadDim:d,valueHeadDim:d,convKernel:n("ssm.conv_kernel"),keyDecay:{rank:n("ssm.time_step_rank"),lowerBound:n("kda.gate_lower_bound")}},streams:{count:n("hyper_connection.count"),eps:Ml(n("hyper_connection.epsilon"))},latent:{heads:h,queryRank:n("attention.q_lora_rank"),rank:l,shared:f,keyDim:p,valueDim:n("attention.value_length_mla"),eps:Ml(n("attention.latent_norm_rms_epsilon"))},perLayer:{dim:n("embedding_length_per_layer_input")}}}function Gy(t,e){let n=t.every(i=>i.type===ge.Q4_K)&&e%256===0;return{bits:n?4:8,halves:n}}function jy(t,e){let{hiddenSize:n,intermediateSize:i}=t,s=t.linear,r=t.latent,o=t.streams,a=t.perLayer;if(!s?.keyDecay||!r||!o||!a)throw new Error("The model's config isn't a Raon-1 nano's.");let u=s.numKeyHeads*s.keyHeadDim,c=2*o.count+(o.count-1)**2,h=(f,p,d=p.reduce((m,g)=>m+g.rows,0))=>({K:f,N:d,parts:p}),l=f=>h(o.count*n,[{tensor:`hc_${f}_fn`,rows:c}],Math.ceil(c/4)*4);return{mixOperator:l("attn"),mixFfn:l("ffn"),...e==="linear_attention"?{inProj:h(n,[{tensor:"attn_qkv",rows:4*u}]),ba:h(n,[{tensor:"ssm_f_a",rows:s.keyDecay.rank+2*s.numKeyHeads}]),decay:h(s.keyDecay.rank,[{tensor:"ssm_f_b",rows:u}]),outProj:h(u,[{tensor:"attn_output",rows:n}])}:{latentIn:h(n,[{tensor:"attn_q_a",rows:r.queryRank},{tensor:"attn_kv_a_mqa",rows:r.rank+r.shared},{tensor:"attn_gate",rows:r.heads*r.valueDim}]),qB:h(r.queryRank,[{tensor:"attn_q_b",rows:r.heads*r.keyDim}]),o:h(r.heads*r.valueDim,[{tensor:"attn_output",rows:n}])},perLayerGate:h(n,[{tensor:"inp_gate",rows:a.dim}]),perLayerProj:h(a.dim,[{tensor:"proj",rows:n}]),gateUp:h(n,[{tensor:"ffn_up",rows:2*i}]),down:h(i,[{tensor:"ffn_down",rows:n}])}}async function*td(t,e,n={}){let i=Ky(e);if(e.metadata.get(`${Es}.hyper_connection.magnitude`)!==1)throw new Error("GGUF: a Raon-1 nano file whose post magnitude isn't folded into its weights is not supported");yield{kind:"config",config:i};let{hiddenSize:s,numLayers:r}=i,o=i.linear,a=i.latent,u=i.streams,c=i.perLayer;if(!o.keyDecay)throw new Error("GGUF: Raon Delta Attention has a per-key decay");let h=o.numKeyHeads*o.keyHeadDim,l=2*u.count+(u.count-1)**2,f=a.keyDim-a.shared,p=F=>{let R=e.tensors.get(F);if(!R)throw new Error(`GGUF: missing tensor ${F}`);return R},d=new Et(n.readAhead??6,24<<20,n.releaseReadBuffers===!0),m=0,g=F=>{let R=p(F);m=Math.max(m,R.byteLength),d.add({key:F,source:t,offset:R.offset,length:R.byteLength})},w=(F,R)=>[`${F}hc_${R}_fn.weight`,`${F}hc_${R}_base.weight`,`${F}hc_${R}_chart.weight`],v=F=>{let R=`blk.${F}.`,N=i.layerTypes[F]==="linear_attention"?["attn_qkv.weight","ssm_f_a.weight","ssm_f_b.weight","attn_output.weight","ssm_conv1d.weight","ssm_dt.bias","ssm_norm.weight"]:["attn_q_a.weight","attn_kv_a_mqa.weight","attn_gate.weight","attn_q_b.weight","attn_k_b.weight","attn_v_b.weight","attn_output.weight","attn_q_a_norm.weight","attn_kv_a_norm.weight"];return[`${R}attn_norm.weight`,`${R}ffn_norm.weight`,...w(R,"attn"),...w(R,"ffn"),...N.map(P=>R+P),`${R}inp_gate.weight`,`${R}proj.weight`,`${R}post_norm.weight`,`${R}ffn_up.weight`,`${R}ffn_down.weight`]};g("per_layer_model_proj.weight"),g("per_layer_proj_norm.weight");for(let F=0;F<r;F++)for(let R of v(F))g(R);g("output_norm.weight");let x=p("token_embd.weight"),[k,y]=x.dims;if(k!==s)throw new Error(`GGUF: token_embd has ${k} columns, expected ${s}`);let b=x.byteLength/y,S=x.type===ge.Q6_K,$=n.embeddingChunkRows??Fl(b,m,S||x.type===ge.Q8_0);for(let F=0;F<y;F+=$)d.add({key:`token_embd.weight@${F}`,source:t,offset:x.offset+F*b,length:Math.min($,y-F)*b});let T=async(F,R)=>{let N=await d.take(F);try{let P=Ro(p(F),N).slice();if(R!==void 0&&P.length!==R)throw new Error(`GGUF: ${F} has ${P.length} values, expected ${R}`);return P}finally{d.release(N)}},O=async(F,R,N=R.reduce((P,D)=>P+D.rows,0))=>{let P=Gy(R.map(I=>p(I.name)),F).halves,D=P?Bt(N,F,4,"halves"):Bt(N,F,8,!1),M=0;for(let{name:I,rows:B}of R){let K=p(I);if(K.dims.length!==2||K.dims[0]!==F||K.dims[1]!==B)throw new Error(`GGUF: ${I} is [${K.dims}], expected [${F}, ${B}]`);if(Fo(K)!==8)throw new Error(`GGUF: ${I}'s type ${K.type} isn't read here`);let X=await d.take(I);P?To(D,M,X,B):Ts(D,M,K,X,B),d.release(X),M+=B}return D},L=async(F,R,N)=>{let P=p(F);if(P.dims.length!==3||P.dims[0]!==R||P.dims[1]!==N||P.dims[2]!==a.heads)throw new Error(`GGUF: ${F} is [${P.dims}], expected [${R}, ${N}, ${a.heads}]`);let D=await d.take(F),M=new Float32Array(R*N*a.heads);Fn(P,D,N*a.heads,M),d.release(D);let I=new Uint16Array(M.length);for(let B=0;B<M.length;B++)I[B]=fn(M[B]);return I},_=async(F,R,N)=>({fn:await N,base:await T(`${F}hc_${R}_base.weight`,l),chart:await T(`${F}hc_${R}_chart.weight`,l*u.count**2+2*u.count**2)}),E=p("per_layer_token_embd.weight");if(E.dims[0]!==c.dim*r||E.dims[1]!==y)throw new Error(`GGUF: per_layer_token_embd is [${E.dims}]`);yield{kind:"perLayer",proj:await O(s,[{name:"per_layer_model_proj.weight",rows:c.dim*r}]),norm:await T("per_layer_proj_norm.weight",c.dim),table:{offset:E.offset,rowBytes:$i(E.type,[E.dims[0],1]),type:E.type,rows:y}};for(let F=0;F<r;F++){let R=`blk.${F}.`,N=i.layerTypes[F],P=jy(i,N),D=J=>{let te=P[J];if(!te)throw new Error(`A ${N} layer has no ${J} matrix.`);return O(te.K,te.parts.map(Y=>({name:`${R}${Y.tensor}.weight`,rows:Y.rows})),te.N)},M=await T(`${R}attn_norm.weight`,s),I=await T(`${R}ffn_norm.weight`,s),B={operator:await _(R,"attn",D("mixOperator")),ffn:await _(R,"ffn",D("mixFfn"))},K,X;if(N==="linear_attention"){let J=await D("inProj"),te=await D("ba"),Y=await D("decay"),V=await D("outProj"),W=p(`${R}ssm_conv1d.weight`);if(W.dims[0]!==o.convKernel||W.dims[1]!==3*h)throw new Error(`GGUF: ${W.name} is [${W.dims}]`);K={inProj:J,ba:te,decay:Y,outProj:V,conv:await T(W.name),a:new Float32Array(o.numKeyHeads),dtBias:await T(`${R}ssm_dt.bias`,h),norm:await T(`${R}ssm_norm.weight`,o.valueHeadDim)}}else{let J=await D("latentIn"),te=await D("qB"),Y=await L(`${R}attn_k_b.weight`,f,a.rank),V=await L(`${R}attn_v_b.weight`,a.rank,a.valueDim),W=await D("o");X={inProj:J,qB:te,kB:Y,vB:V,o:W,qNorm:await T(`${R}attn_q_a_norm.weight`,a.queryRank),kvNorm:await T(`${R}attn_kv_a_norm.weight`,a.rank)}}let ie={gate:await D("perLayerGate"),proj:await D("perLayerProj"),norm:await T(`${R}post_norm.weight`,s)},se=await D("gateUp"),G=await D("down"),H={type:N,operatorNorm:M,ffnNorm:I,gateUp:se,down:G,mix:B,perLayer:ie};K&&(H.linear=K),X&&(H.latent=X),yield{kind:"layer",layer:F,value:H}}yield{kind:"finalNorm",value:await T("output_norm.weight",s)};let C=S?void 0:new Float32Array($*s);for(let F=0;F<y;F+=$){let R=Math.min($,y-F),N=await d.take(`token_embd.weight@${F}`),P=Bt(R,s,S?6:8,!1);if(S)Mo(P,0,N,R);else if(x.type===ge.Q8_0)Ts(P,0,x,N,R);else{let D=C.subarray(0,R*s);Fn(x,N,R,D),Vt(P,0,D,R,n.requantStats)}d.release(N),yield{kind:"embedding",value:P,row0:F,totalRows:y}}}async function*nd(t,e={}){let n=e.header??await _i(t);if(n.metadata.get("general.architecture")==="raon1nano"){yield*td(t,n,e);return}let i=[...n.tensors.values()].some(B=>B.type===ge.Q5_K||B.type===ge.Q4_1)?Yp():null,s=B=>{let K=n.tensors.get(B);if(!K)throw new Error(`GGUF: missing tensor ${B}`);return K},r=n.tensors.get("rope_freqs.weight"),o=r?await Wy(t,r):void 0,a=Qy(n,o);yield{kind:"config",config:a};let{hiddenSize:u,intermediateSize:c,numHeads:h,numKvHeads:l,headDim:f}=a,p=Mn(h,f,a.ropeDimsFull),d=Mn(l,f,a.ropeDimsFull),m=Mn(1,f,a.ropeDimsFull),g=new Et(e.readAhead??6,24<<20,e.releaseReadBuffers===!0),w=0,v=B=>{let K=s(B);w=Math.max(w,K.byteLength),g.add({key:B,source:t,offset:K.offset,length:K.byteLength})},x=!!a.linear,k=n.metadata.get("general.architecture")==="lfm2",y=k?"token_embd_norm.weight":"output_norm.weight",b=B=>{let K=`blk.${B}.`,X=k?["attn_norm","ffn_norm"]:x?["attn_norm","post_attention_norm"]:["attn_norm","post_attention_norm","ffn_norm","post_ffw_norm"];return a.layerTypes[B]==="linear_attention"?X.push("attn_qkv","attn_gate","ssm_beta","ssm_alpha","ssm_out","ssm_conv1d","ssm_a","ssm_dt.bias","ssm_norm"):x?X.push("attn_q","attn_k","attn_v","attn_output","attn_q_norm","attn_k_norm"):a.layerTypes[B]==="conv"?X.push("shortconv.in_proj","shortconv.out_proj","shortconv.conv"):X.push("attn_q","attn_k","attn_v",...k?[]:["attn_gate"],"attn_output","attn_q_norm","attn_k_norm"),X.push("ffn_gate","ffn_up","ffn_down"),X.map(ie=>ie==="ssm_a"||ie.endsWith(".bias")?`${K}${ie}`:`${K}${ie}.weight`)};for(let B=0;B<a.numLayers;B++)for(let K of b(B))v(K);v(y);let S=s("token_embd.weight"),[$,T]=S.dims;if($!==u)throw new Error(`GGUF: token_embd has ${$} columns, expected ${u}`);let O=S.byteLength/T,L=S.type===ge.Q6_K||S.type===ge.Q4_0||S.type===ge.Q8_0,_=e.embeddingChunkRows??Fl(O,w,L);for(let B=0;B<T;B+=_){let K=Math.min(_,T-B);g.add({key:`token_embd.weight@${B}`,source:t,offset:S.offset+B*O,length:K*O})}let E=async B=>{let K=await g.take(B);try{return Ro(s(B),K)}finally{g.release(K)}},C=async(B,K=u,X)=>{let ie=await E(B);if(ie.length!==K)throw new Error(`GGUF: ${B} has ${ie.length} values, expected ${K}`);return X?Hy(ie,X):ie},F=new Map,R=(B,K,X,ie,se=!1)=>{if(!e.reusePieces)return Bt(K,X,ie,se?"halves":!1);let G=F.get(B);if(!G){G=Bt(K,X,ie,se?"halves":!1);for(let H of[G.quants,G.scales,...G.zeroHalves?[G.zeroHalves]:[]])vu.add(H.buffer);F.set(B,G)}return{...G}},N=async(B,K)=>{let X=K.map(V=>s(V.name)),{bits:ie,halves:se}=Uy(X,B),G=K.reduce((V,W)=>V+W.rows,0),H=R(`${K.map(V=>V.name.replace(/^blk\.\d+\./,"")).join("+")}:${G}x${B}:${ie}${se?"k":""}`,G,B,ie,se),J=0,te=new Map,Y=new Map(K.map((V,W)=>[V.name,W]));try{for(let V=0;V<K.length;V++){let{name:W,rows:Q,perm:oe,tensorRows:ve=Q}=K[V],ue=X[V];if(ue.dims[0]!==B||ue.dims[1]!==ve||ue.dims.length!==2)throw new Error(`GGUF: ${W} is [${ue.dims}], expected [${B}, ${ve}]`);let ye=te.get(W);ye||te.set(W,ye=await g.take(W)),se?To(H,J,ye,Q,oe):Ts(H,J,ue,ye,Q,oe,i),Y.get(W)===V&&(g.release(ye),te.delete(W)),J+=Q}}finally{for(let V of te.values())g.release(V)}return H};for(let B=0;B<a.numLayers;B++){let K=`blk.${B}.`,X=a.layerTypes[B],ie=X==="full_attention",se=await C(`${K}attn_norm.weight`),G=x||k?void 0:await C(`${K}post_attention_norm.weight`),H=await C(x?`${K}post_attention_norm.weight`:`${K}ffn_norm.weight`),J=x||k?void 0:await C(`${K}post_ffw_norm.weight`),te,Y,V=!1,W;if(X==="linear_attention"){let ue=a.linear;if(!ue)throw new Error("The model has no Gated DeltaNet shapes.");let ye=ue.numKeyHeads*ue.keyHeadDim,be=ue.numValueHeads*ue.valueHeadDim,me=2*ye+be,ce=await N(u,[{name:`${K}attn_qkv.weight`,rows:me},{name:`${K}attn_gate.weight`,rows:be}]),Re=await N(u,[{name:`${K}ssm_beta.weight`,rows:ue.numValueHeads},{name:`${K}ssm_alpha.weight`,rows:ue.numValueHeads}]),Ge=await N(be,[{name:`${K}ssm_out.weight`,rows:u}]),_e=s(`${K}ssm_conv1d.weight`);if(_e.dims[0]!==ue.convKernel||_e.dims[1]!==me)throw new Error(`GGUF: ${_e.name} is [${_e.dims}]`);let Ie=await E(_e.name);W={inProj:ce,ba:Re,outProj:Ge,conv:Ie,a:await C(`${K}ssm_a`,ue.numValueHeads),dtBias:await C(`${K}ssm_dt.bias`,ue.numValueHeads),norm:await C(`${K}ssm_norm.weight`,ue.valueHeadDim)}}else if(x){let ue=h*f,ye=Ie=>Int32Array.from({length:ue},(Wt,vn)=>Math.floor(vn/f)*2*f+(Ie?f:0)+vn%f),be=l*f,me=`${K}attn_q.weight`,ce=await N(u,[{name:me,rows:ue,perm:ye(!1),tensorRows:2*ue},{name:`${K}attn_k.weight`,rows:be},{name:`${K}attn_v.weight`,rows:be},{name:me,rows:ue,perm:ye(!0),tensorRows:2*ue}]),Re=await N(ue,[{name:`${K}attn_output.weight`,rows:u}]),Ge=await C(`${K}attn_q_norm.weight`,f),_e=await C(`${K}attn_k_norm.weight`,f);Y={qkvg:ce,o:Re,qNorm:Ge,kNorm:_e}}else if(X==="conv"){let ue=await N(u,[{name:`${K}shortconv.in_proj.weight`,rows:3*u}]),ye=await N(u,[{name:`${K}shortconv.out_proj.weight`,rows:u}]),be=s(`${K}shortconv.conv.weight`);if(be.dims[0]!==a.convKernel||be.dims[1]!==u)throw new Error(`GGUF: ${be.name} is [${be.dims}]`);let me=await E(be.name);te={inProj:ue,outProj:ye,kernel:me}}else{let ue=l*f;V=ie;let ye=await N(u,[{name:`${K}attn_q.weight`,rows:h*f,perm:ie?p:void 0},{name:`${K}attn_k.weight`,rows:ue,perm:ie?d:void 0},{name:`${K}attn_v.weight`,rows:ue},...k?[]:[{name:`${K}attn_gate.weight`,rows:h}]]),be=await N(h*f,[{name:`${K}attn_output.weight`,rows:u}]),me=await C(`${K}attn_q_norm.weight`,f,ie?m:void 0),ce=await C(`${K}attn_k_norm.weight`,f,ie?m:void 0);Y={qkvg:ye,o:be,qNorm:me,kNorm:ce}}let Q=await N(u,[{name:`${K}ffn_gate.weight`,rows:c},{name:`${K}ffn_up.weight`,rows:c}]),oe=await N(c,[{name:`${K}ffn_down.weight`,rows:u}]),ve={type:X,operatorNorm:se,ffnNorm:H,gateUp:Q,down:oe};G&&(ve.postOperatorNorm=G),J&&(ve.postFfnNorm=J),te&&(ve.conv=te),Y&&(ve.attention=Y),W&&(ve.linear=W),yield{kind:"layer",layer:B,value:ve,...V&&{headsReordered:V}}}yield{kind:"finalNorm",value:await C(y)};let P=S.type===ge.Q6_K,D=S.type===ge.Q4_0||S.type===ge.Q8_0,M=P?6:S.type===ge.Q4_0?4:8,I=P||D?void 0:new Float32Array(_*u);for(let B=0;B<T;B+=_){let K=Math.min(_,T-B),X=await g.take(`token_embd.weight@${B}`),ie=R(`token_embd:${K}x${u}:${M}`,K,u,M);if(P)Mo(ie,0,X,K);else if(I){let se=I.subarray(0,K*u);Fn(S,X,K,se),Vt(ie,0,se,K,e.requantStats)}else Ts(ie,0,S,X,K,void 0,i);g.release(X),yield{kind:"embedding",value:ie,row0:B,totalRows:T}}if(e.releaseReadBuffers)for(let B of F.values())for(let K of[B.quants,B.scales,...B.zeroHalves?[B.zeroHalves]:[]])K.buffer.transfer?.(0);F.clear()}function Fl(t,e,n){if(!n||t<=0)return 512;let i=Math.min(4<<20,e/3);return Math.max(512,Math.min(2048,Math.floor(i/t)&-4))}function Uy(t,e){let n=t.every(s=>s.type===ge.Q4_K)&&e%256===0,i=n?4:Fo(t[0]);for(let s of t)if(!n&&Fo(s)!==i)throw new Error(`GGUF: ${s.name} can't be combined with ${t[0].name}`);return{bits:i,halves:n}}function Fo(t){switch(t.type){case ge.Q4_0:return 4;case ge.Q8_0:case ge.Q4_1:case ge.Q4_K:case ge.Q5_K:case ge.Q6_K:case ge.F16:case ge.F32:return 8;default:throw new Error(`GGUF: ${t.name} has tensor type ${t.type}, which this loader doesn't take (Q4_0, Q8_0, Q4_1, Q4_K, Q5_K, Q6_K, F16, F32 do)`)}}var Rn=32,Ri=new Float32Array(0);function Ts(t,e,n,i,s,r,o){if(n.type===ge.Q4_0)return zp(t,e,i,s,r);if(n.type===ge.Q8_0)return Kp(t,e,i,s,r);if(!r&&o&&(n.type===ge.Q5_K||n.type===ge.Q4_1)&&o(n.type===ge.Q5_K?"q5k":"q41",t,e,i,s))return;if(!r){let u=$i(n.type,[t.K,1]);Ri.length<Rn*t.K&&(Ri=new Float32Array(Rn*t.K));for(let c=0;c<s;c+=Rn){let h=Math.min(Rn,s-c),l=Ri.subarray(0,h*t.K);Fn(n,i.subarray(c*u,(c+h)*u),h,l),Vt(t,e+c,l,h)}return}let a=$i(n.type,[t.K,1]);Ri.length<Rn*t.K&&(Ri=new Float32Array(Rn*t.K));for(let u=0;u<s;u+=Rn){let c=Math.min(Rn,s-u),h=Ri.subarray(0,c*t.K);for(let l=0;l<c;l++){let f=r[u+l];if(f<0||(f+1)*a>i.length)throw new Error(`GGUF: ${n.name} has no row ${f}`);Fn(n,i.subarray(f*a,(f+1)*a),1,h.subarray(l*t.K,(l+1)*t.K))}Vt(t,e+u,h,c)}}function Fn(t,e,n,i){let s=t.dims[0];if(t.type===ge.Q6_K)return Wp(e,n,s,i);if(t.type===ge.Q5_K)return Xp(e,n,s,i);if(t.type===ge.Q4_K)return Qp(e,n,s,i);if(t.type===ge.Q4_1)return Hp(e,n,s,i);if(t.type===ge.Q8_0)return Vp(e,n,s,i);if(t.type===ge.F16){let r=Qe();for(let o=0;o<n*s;o++)i[o]=r[e[2*o]|e[2*o+1]<<8];return}if(t.type===ge.F32)return i.set(Ss(e.subarray(0,n*s*4)));throw new Error(`GGUF: can't convert ${t.name} (type ${t.type}) to floats`)}function Ro(t,e){if(t.type===ge.F32)return Ss(e);if(t.type===ge.F16)return Ot(e);throw new Error(`GGUF: ${t.name} has type ${t.type}, expected F32 or F16`)}async function Wy(t,e){return Ro(e,await t.read(e.offset,e.byteLength))}function Hy(t,e){let n=new Float32Array(e.length);for(let i=0;i<e.length;i++)n[i]=t[e[i]];return n}function Rl(t){return Number(t.toPrecision(7))}function Qy(t,e){let n=t.metadata,i=n.get("general.architecture");if(typeof i!="string")throw new Error("GGUF: no general.architecture");if(!["lfm2","lfm3","qwen35"].includes(i))throw new Error(`GGUF: unsupported architecture ${i}`);if(i==="lfm2"&&t.tensors.has("output.weight"))throw new Error("GGUF: LFM2 models with a separate output head are not supported.");let s=L=>{let _=n.get(L)??n.get(`${i}.${L}`);if(_===void 0)throw new Error(`GGUF: missing metadata ${i}.${L}`);return _},r=(L,_)=>{if(_!==void 0&&n.get(L)===void 0&&n.get(`${i}.${L}`)===void 0)return _;let E=s(L);if(typeof E!="number")throw new Error(`GGUF: ${L} is not a number`);return E},o=L=>{let _=n.get(`${i}.${L}`);if(_!==void 0&&Array.isArray(_))return _},a=r("block_count"),u=r("embedding_length"),c=r("attention.head_count"),h=n.get(`${i}.attention.head_count_kv`),l=Array.isArray(h)?h.map(Number):Array.from({length:a},()=>Number(h??c));if(l.length!==a)throw new Error("GGUF: head_count_kv doesn't have one entry per layer");let f=o("attention.sliding_window_pattern"),p=r("attention.sliding_window",0),d=i==="qwen35",m=d?r("full_attention_interval",4):0,g=l.map((L,_)=>d?(_+1)%m===0?"full_attention":"linear_attention":L===0?"conv":f?.[_]??(i==="lfm2"&&p>0)?"sliding_attention":"full_attention"),w=Math.max(...l);if(l.some(L=>L!==0&&L!==w))throw new Error("GGUF: attention layers with different KV head counts are not supported");let v=r("attention.key_length",u/c),x=r("rope.dimension_count",v),k=x;if(e){let L=0;for(;L<e.length&&e[L]===1;)L++;for(let _=L;_<e.length;_++)if(!(e[_]>1e20))throw new Error("GGUF: rope_freqs holds scaling factors, which this loader doesn't support");if(e.length*2!==x)throw new Error("GGUF: rope_freqs length doesn't match");k=L*2}let y=t.tensors.get("token_embd.weight");if(!y)throw new Error("GGUF: missing tensor token_embd.weight");let b=(L,_)=>{let E=n.get(`tokenizer.ggml.${L}`);return typeof E=="number"?E:_},S=n.get(`${i}.feed_forward_length`),$=t.tensors.get("blk.0.ffn_gate.weight"),T=typeof S=="number"?S:$?.dims[1]??Number.NaN;if($&&$.dims[1]!==T)throw new Error(`GGUF: feed_forward_length ${T} doesn't match ffn_gate rows ${$.dims[1]}`);let O=d?{numKeyHeads:r("ssm.group_count"),numValueHeads:r("ssm.time_step_rank"),keyHeadDim:r("ssm.state_size"),valueHeadDim:r("ssm.inner_size")/r("ssm.time_step_rank"),convKernel:r("ssm.conv_kernel")}:void 0;if(O&&O.numKeyHeads!==O.numValueHeads)throw new Error("GGUF: Gated DeltaNet with more value heads than key heads isn't supported");return{format:"gguf",hiddenSize:u,intermediateSize:T,numLayers:a,numHeads:c,numKvHeads:w,headDim:v,vocabSize:y.dims[1],layerTypes:g,slidingWindow:p,contextLength:r("context_length",8192),ropeThetaFull:Rl(r("rope.freq_base")),ropeThetaSliding:Rl(r("rope.freq_base_swa",r("rope.freq_base"))),ropeDimsFull:k,ropeDimsSliding:x,normEps:Rl(r("attention.layer_norm_rms_epsilon")),convKernel:O?O.convKernel:r("shortconv.l_cache"),bosTokenId:b("bos_token_id",-1),eosTokenId:b("eos_token_id",-1),padTokenId:b("padding_token_id",-1),attentionGate:i!=="lfm2",...d&&{gatePerDim:!0,ropeFreqDims:x,linear:O}}}var A={webgpu:1,lanes:0,fusedAdd:3,nativeHead:1,nativeHeadSplit:1,q6Order:1,nativeExpanded:1,nativeExpandedThreads:32,nativePrep:1,nativePick:1,bufferMatvec:1,bufferPairs:-1,bufferMatvecThreads:64,bufferBlocks:16,bufferGemm:1,bufferGemm8:1,gemmRowGroups:0,gemmColumnBands:1,glColumnBands:0,nativePromptMatmul:1,nativeRecurrence:1,promptPrep:-1,promptConv:-1,chunkLoop:1,recurrenceRows:16,nativeAttend:1,flashKeys:hs,sliceGroups:1024,splitFragments:4096,streamMatvec:0,maxSplit:16,rmsParts:64,attendChunkTexels:64,attendChunkTexelsDecode:256,scoreTexels:2048,quad:1,f16Matmul:1,f16MinRows:64,blockingReads:1,halfPartials:1,packZeros:1,unormBytes:1,wordEmbedding:1,glScratch8:1,q6Split:-1,layerRgba4:-1,fastPick:1,renderHints:1,cacheState:1,f16Half:0,fusePromptInputs:1,f16Pack:-1,f16ScratchMiB:32,tuneLayers:8,f16ScratchBytesMiB:-1,f16ActivationBuffers:1,quadSliceK:512,quadMaxSplit:4,headSplit:4,q6HeadSplit:2,q6Words:1,q6Expanded:-1,q6UploadGpu:1,ggufEmbeddingRows:0,ggufReadAhead:6,syncReads:1,readerWorker:1,readerAhead:6,readerAheadMiB:48,releaseOnnxReads:1,uploadAhead:1,packingProbeRows:0,q6FoldNorm:1,foldNorm:2,foldEach:1,attendDecodeChunking:1,flashDecode:0,flashChunkTexels:32,flashPast:128,flashPanels:2,flashUnroll:1,flashOnline:1,segmentGroup:0,qInCache:1,draftMatch:2,draftStart:4,guessDrafts:0,linearDrafts:1,scoreRows:0,fuseConv:1,fuseLinear:1,streamInline:1,streamSplit:1,streamNative:1,paceLayers:4,paceAhead:2,submissionReads:1<<28,submissionMs:4,fencePolls:32,promptFenceSpinMs:.25,timedFencePolls:1,slowFencePromptFps:40,presentationFrames:4,decodePaceLayers:-1,embeddingPanelRows:2048,headPaceRows:16,paceAttention:4,flushLayers:1,lastRowOnly:1,warmSubset:1,deferWarmUp:1,linChunk:32,linChunkMin:4,kvStep:512,promptBatch:0,quadMinBatch:256,linearSnapshots:2},Vy=.95,Xy=1.2,Yy=4,Jy=.8,Ci=(t,e,n)=>t.length>0&&t.length===e.length&&t.every((i,s)=>i<e[s]*n),Ms=t=>{let e=0;for(let n of t)n.length>1&&(e=Math.max(e,(Math.max(...n)-Math.min(...n))/Math.min(...n)));return Math.min(Vy,1/(1+e))},Zy=t=>t.every(e=>e.length>1)&&t.some(e=>e[0]>e2*Math.min(...e.slice(1)))?t.map(e=>e.slice(1)):t,e2=1.25,sd=250,rd=4;function fd(t){let{submissionReads:e,submissionOverlap:n,submissionWindow:i,submissionMs:s,submissionRetime:r,...o}=t;return t.submissionMs===void 0?{...o,f16Pack:null}:{...o,submissionRetime:1}}function od(t){if(t.length>16)throw new RangeError(`A batch's penalty rows can't pass ${16}.`);let e=new Array(64).fill(-1);return t.forEach((n,i)=>e.splice(i*4,4,...n)),{uSeenRows:{ivec4s:e},uSeenRowCount:{int:t.length}}}function pd(t){return!!t.submissionRetime||t.submissionMs===void 0&&t.submissionReads!==void 0}function t2(t,e){return(t.f16Pack??null)===(e.f16Pack??null)&&(t.f16Matmul??null)===(e.f16Matmul??null)}function dd(t,e){let i=t2(t,e)&&e.submissionOverlap!==0&&t.submissionMs!==void 0&&t.submissionMs<=(e.submissionMs??1/0)?t:e;return{...e,rmsParts:t.rmsParts??e.rmsParts,submissionReads:i.submissionReads,submissionOverlap:i.submissionOverlap,submissionWindow:i.submissionWindow,submissionMs:i.submissionMs,submissionRetime:0}}var ad=(t,e)=>(t*7919+13)%e,n2=8,Se=1024,i2=8,ud=32,s2=128,cd=1024,Cl=16,r2=128,ut=256,Fs=64,Co=Uint16Array.from({length:256},(t,e)=>{if(e===0)return 0;let n=Math.floor(Math.log2(e));return n+15<<10|(e/2**n-1)*1024&1023}),he=8,ld=32,o2=1024,hd=3;function a2(t,e,n){let i=new Uint32Array(t.buffer,t.byteOffset,t.byteLength/4),s=new Uint32Array(i.length);for(let r=0;r<e;r++)for(let o=0;o<n;o++){let a=(r*n+o)*256;for(let u=0;u<4;u++)for(let c=0;c<16;c++){let h=a+(u*16+c)*4,l=a+((c>>1)*8+(c&1)*4+u)*4;s[l]=i[h],s[l+1]=i[h+1],s[l+2]=i[h+2],s[l+3]=i[h+3]}}return s}var Pi=class t{static f16Plan(e,n,i,s){let r=i*8,o=Math.floor(e.width/(Math.ceil(n/e.hd)*r));if(o>=1){let c=Math.ceil(s/Math.min(o,s));return{group:Math.ceil(s/c),rows:n}}let a=Math.max(4,Math.floor(e.width/r)*e.hd),u=Math.ceil(n/a);return{group:1,rows:Math.min(a,Math.ceil(n/u/4)*4)}}gpu;config;contextLength=0;contextCap;kvShift=0;kvPositions=0;chunkBufs=new Map;kvBlockRows;batchSize;baseBatch;capacity;precision;bytes;ringCache;layers=[];embedding;quadMatmuls;mrt={scaled:!0,quad:!0,conv:!0,chunks:!0,lin:!0,linFused:!0};noMrt;chunkedRecurrence;scaleBatch;quads=new Map;finalNorm;ropeFull;ropeSliding;position=0;images=[];imagePositions="grid";batchRope={pos0:0};ropePositions=null;buffers;constructor(e,n={}){let i=n.contextLength;if(i!==void 0&&!(Number.isInteger(i)&&i>=hd))throw new Error(`A context length is a whole number of tokens, at least ${hd}; got ${i}.`);this.gpu=n.gpu??new Xn(e),this.contextCap=i??1/0,this.noMrt=new Set(n.noMrt??[]),this.chunkedRecurrence=n.chunkedRecurrence??!0,this.kvBlockRows=n.kvBlockRows??1/0,this.baseBatch=n.batchSize??128,this.batchSize=this.baseBatch,this.capacity=this.batchSize+this.batchSize/8,this.scaleBatch=n.scaleBatch??!0,this.precision=n.matmulPrecision??"highp",this.gpu.hints=A.renderHints,this.gpu.cacheState=A.cacheState>0,this.gpu.coopThreads=Math.max(0,this.tuned.lanes??A.lanes),this.gpu.presentationFrames=A.presentationFrames,this.gpu.configurePacing(this.tuned.submissionReads??A.submissionReads,A.submissionMs),this.gpu.pollsBeforeSleep=A.fencePolls,this.gpu.promptSpinMs=A.promptFenceSpinMs,this.gpu.timedPolls=A.timedFencePolls>0,this.gpu.slowFencePromptFps=A.slowFencePromptFps,this.gpu.presentationFrames=A.presentationFrames,this.bytes=(n.weightTexels??"bytes")==="bytes",this.ringCache=n.ringCache??!0,this.quadMatmuls=n.quadMatmuls??this.baseBatch>=A.quadMinBatch;for(let s of n.skip??[])this.gpu.skip.add(s)}async load(e,n,i){let s=performance.now();this.loadMs={reading:0,uploading:0,pacing:0,convert:0,scratch:0,packing:0,matvec:0};let r=!1;for await(let a of e){i?.throwIfAborted();let u=performance.now();if(this.loadMs.reading+=u-s,r&&(r=!1,await this.gpu.pace(Math.max(0,A.uploadAhead),!0),this.loadMs.pacing+=performance.now()-u),a.kind==="config")this.configure(a.config);else if(a.kind==="embedding"){let{value:c,row0:h=0,totalRows:l=c.N}=a;if(h===0&&(this.embeddingRows=l),h===0&&c.bits===6&&A.q6Expanded<0&&(!this.canExpandHead(c.K)&&!this.q6SplitTimed()?this.headChoice={expanded:!1,split:this.q6HeadSplit}:this.headChoice||await this.chooseHead(c)),h===0&&this.resizeScoreBuffers(),h===0){let f=c.bits===4&&A.wordEmbedding>0&&this.nativeHeadOn;this.embedding=this.allocateMatrix(l,c.K,c.bits,!!c.zeros,c.bits===4&&!f&&this.fitsRgba4(l,c.K),!1,f)}if(h===0&&c.N<l)for(let f of this.matrixTextures(this.embedding))this.gpu.zero(f);this.writeMatrix(this.embedding,c,h),h===0&&this.embeddingSamples.clear();for(let f=0;f<n2;f++){let p=ad(f,this.config.vocabSize),d=p>=h&&p<h+c.N?ed(c,p-h):null;d&&this.embeddingSamples.set(p,d)}}else a.kind==="finalNorm"?(this.finalNorm=this.vector(a.value),this.finalNormValues=a.value.slice()):a.kind==="perLayer"?this.perLayer={proj:this.matrix(a.proj),norm:this.vector(a.norm),table:a.table}:(this.layoutChoice||await this.chooseLayout(a.value.gateUp),this.layers[a.layer]=this.layer(a.value));if(this.gpu.readsPerSlice>0&&(this.gpu.flush(),r=!0),n?.(a),this.gpu.isLost)throw new ae("The GPU context was lost while loading.");s=performance.now(),this.loadMs.uploading+=s-u}if(!this.embedding||!this.finalNorm||this.layers.length!==this.config.numLayers)throw new Error("The model's weights are incomplete.");let o=performance.now();this.quadMatmuls&&this.usesF16()&&this.f16Scratch(),await this.gpu.finish(),this.loadMs.scratch=performance.now()-o,this.expandedUpload=new Uint8Array(0),this.repackUpload=new Uint32Array(0),this.q4Repack=void 0,this.q6High=new Uint16Array(0),this.q6Sub=new Uint32Array(0),this.q6SplitWasm=void 0,this.orderStage&&this.gpu.delete(this.orderStage),this.orderStage=null,this.uploads=new Uint32Array(0),o=performance.now(),await this.choosePromptPacking(i),this.loadMs.packing=performance.now()-o,o=performance.now(),i?.throwIfAborted(),await this.chooseMatvec(),this.loadMs.matvec=performance.now()-o}configure(e){if(this.config=e,this.legacyF16=null,this.scaleBatch){let r=9728/(e.hiddenSize+e.intermediateSize),o=2**Math.max(0,Math.min(2,Math.round(Math.log2(r))));this.batchSize=this.baseBatch*o,this.capacity=this.batchSize+this.batchSize/8}let n=this.gpu.limits.maxTextureSize,i=this.kvWidth();this.kvShift=Math.min(Math.floor(Math.log2(Math.min(n,this.kvBlockRows))),Math.ceil(Math.log2(Math.max(2,e.contextLength)))),this.contextLength=Math.min(e.contextLength,this.contextCap,Math.floor(n/i)*2**this.kvShift),this.kvPositions=Math.min(cd,2**this.kvShift);let s=(r,o)=>!this.noMrt.has(r)&&this.gpu.canRender(o);if(this.mrt={scaled:s("scaled",[q.RGBA32F,q.RGBA32UI]),quad:s("quad",[q.RGBA32UI,q.RGBA32UI]),conv:s("conv",[q.RGBA32UI,q.RGBA32F]),chunks:s("chunks",[q.RGBA32F,q.RGBA32F,q.RGBA32F]),lin:s("lin",[q.RGBA32F,q.RGBA32F]),linFused:s("lin",[q.RGBA32F,q.RGBA32F,q.RGBA32F,q.RGBA32F])},this.quadMatmuls&&=this.mrt.quad,this.mrt.chunks||(this.contextLength=Math.min(this.contextLength,4*A.scoreTexels)),this.buffers=this.allocate(),this.linDims()&&this.chunkedRecurrence&&A.linChunk>0&&this.linChunkBuffers(A.linChunk),this.quadMatmuls){let r=this.buffers;for(let o of[r.opOut,r.bcx,r.qkvg,r.gateUp,r.ffnOut,r.lin?.inProj,r.streams?.gate])o&&o.width*o.height>1&&this.quads.set(o.id,this.gpu.texture(q.RGBA32UI,o.width,o.height))}this.ropeFull=this.ropeTable(e.ropeThetaFull,e.ropeDimsFull),this.ropeSliding=e.layerTypes.includes("sliding_attention")?this.ropeTable(e.ropeThetaSliding,e.ropeDimsSliding):this.ropeFull}ropeTable(e,n){let{headDim:i}=this.config,s=this.config.ropeFreqDims??i,r=i/2,o=tt+Math.ceil(this.contextLength/tt),a=new Float32Array(o*r*2);for(let u=0;u<o;u++){let c=u<tt?u:(u-tt)*tt;for(let h=0;h<r;h++){let l=h<n/2?e**(-2*h/s):0,f=c*l;a[u*i+h]=Math.cos(f),a[u*i+r+h]=Math.sin(f)}}return this.gpu.texture(q.RGBA32F,i/4,o,{format:q.RGBA,type:q.FLOAT,pixels:a})}f32(e,n){return this.gpu.texture(q.RGBA32F,e/4,n)}h2(e,n){return this.gpu.texture(q.RGBA32UI,e/8,n)}pair(e,n){return this.gpu.texture(q.RGBA32UI,e/4,Math.ceil(n/2))}qkvgDims(){let e=this.config;return e.latent?e.latent.queryRank+e.latent.rank+e.latent.shared+e.latent.heads*e.latent.valueDim:(e.numHeads+2*e.numKvHeads)*e.headDim+(e.gatePerDim?e.numHeads*e.headDim:e.numHeads)}linDims(){let e=this.config.linear;if(!e)return null;let n=e.numKeyHeads*e.keyHeadDim,i=e.numValueHeads*e.valueHeadDim;return{K:n,V:i,C:2*n+i,H:e.numValueHeads,l:e}}linChunks=null;linChunkBuffers(e){let n=this.linDims();if(!n)throw new Error("The model's config has no Gated DeltaNet shapes.");if(this.linChunks?.chunk===e)return this.linChunks.textures;for(let r of Object.values(this.linChunks?.textures??{}))this.gpu.delete(r);let i=this.capacity,s={cum:this.f32(n.l.keyDecay?n.K:n.H,i),a:this.f32(n.H*e,i),t:this.f32(n.H*e,i),p:this.f32(n.H*e,i),u:this.f32(n.V,i),w:this.f32(n.K,i),oi:this.f32(n.V,i),qp:this.f32(n.K,i)};return this.linChunks={chunk:e,textures:s},s}allocate(){let e=this.config,n=this.capacity,i=e.hiddenSize,s=this.qkvgDims(),r=this.linDims(),o=e.numHeads*e.headDim,a=e.intermediateSize,u=e.layerTypes.includes("conv"),c=m=>u?m():this.gpu.texture(q.RGBA32UI,1,1),h=e.layerTypes.includes("linear_attention")?1:he,l=i/4+st+i/8,f=[0,1].map(()=>this.gpu.texture(q.RGBA32F,l,n)),p=n>2*he?he:n,d=p<n?[0,1].map(()=>this.gpu.texture(q.RGBA32F,l,p)):f;return{ids:this.gpu.texture(q.R32UI,1,n),residual:f,residualLarge:f,residualSmall:d,scaled:[0,1].map(()=>this.gpu.texture(q.RGBA32UI,l,p)),rms:this.gpu.texture(q.RGBA32F,st,n),normed:this.h2(i,n),opOut:this.pair(i,2*n),bcx:c(()=>this.pair(3*i,this.quadMatmuls?2*n:n)),convOut:c(()=>this.h2(i,n)),convSmall:c(()=>this.gpu.texture(q.RGBA32UI,i/4,this.convRows())),qkvg:this.pair(s,2*n),q:this.f32(e.numHeads*e.headDim,n),scores:r?[]:Array.from({length:this.headGroup()},()=>this.gpu.texture(q.RGBA32F,Math.min(A.scoreTexels,Math.ceil(this.contextLength/4)),e.numHeads/this.headGroup()*Math.min(n,this.scoreRows()))),attnOut:this.h2(o,n),gateUp:this.pair(2*a,n),act:this.h2(a,n),ffnOut:this.pair(i,2*n),lastNormed:this.h2(i,he),logits:this.gpu.texture(q.RGBA32F,Se,Math.ceil(e.vocabSize/4/Se)*h),mask:this.gpu.texture(q.R8UI,Se*4,Math.ceil(e.vocabSize/4/Se)),chunkMax:this.gpu.texture(q.RGBA32F,Math.ceil(e.vocabSize/ut),he),chunkRank:this.gpu.texture(q.RGBA32F,Math.ceil(e.vocabSize/ut),he),chunkByRank:this.gpu.texture(q.RGBA32F,Fs,he),candidates:this.gpu.texture(q.RGBA32F,ut/4+2,Fs*he),partial:this.gpu.texture(A.halfPartials>0&&this.gpu.canRender([q.RGBA16F])?q.RGBA16F:q.RGBA32F,Math.max(2*e.intermediateSize,s,3*i,r?r.C+r.V:0)/4,he*32),lin:r&&{inProj:this.pair(r.C+r.V,2*n),ba:this.pair(2*r.H+(r.l.keyDecay?.rank??0),2*n),gates:this.f32(2*r.H+(r.l.keyDecay?r.K:0),n),rank:r.l.keyDecay?this.h2(r.l.keyDecay.rank,n):null,qkv:this.f32(r.C,n),qk:this.f32(2*r.K,n),delta:this.f32(r.V,n),o:this.f32(r.V,n),out:this.h2(r.V,n),small:{qkv:this.f32(r.C,r.l.convKernel-1),delta:this.f32(r.V,r.l.convKernel-1),o:this.f32(r.V,r.l.convKernel-1),k:this.f32(r.V,r.l.convKernel-1),decay:this.f32(r.V,r.l.convKernel-1)}},streams:e.streams&&this.streamBuffers(n)}}streamBuffers(e){let n=this.config,i=n.hiddenSize,s=n.streams.count,r=n.perLayer?n.perLayer.dim*(n.perLayer.layers??n.numLayers):0,o=n.latent;return{s:[0,1].map(()=>this.f32(s*i,e)),flat:this.gpu.texture(q.RGBA32UI,s*i/8+3*ni,e),ones:this.vector(new Float32Array(s*i).fill(1)),mixes:this.pair(20,2*e),selector:this.gpu.texture(A.halfPartials>0&&this.gpu.canRender([q.RGBA16F])?q.RGBA16F:q.RGBA32F,5,Math.min(this.gpu.limits.maxTextureSize,e*A.maxSplit)),coef:this.f32(36,e),picked:this.f32(20,e),inputs:this.f32(Math.max(r,4),e),gate:this.pair(n.perLayer?.dim??4,2*e),gated:this.h2(n.perLayer?.dim??8,e),queryLatent:o?this.h2(o.queryRank,e):null,latentGate:o?this.h2(o.heads*o.valueDim,e):null,latentOut:o?this.h2(o.heads*o.valueDim,e):null}}convRows(){return Math.max(he,this.config.convKernel-1)}kvWidth(){let e=this.config;return 2*e.numKvHeads*e.headDim/8}kvTexture(e){let n=2**this.kvShift;return this.gpu.texture(q.RGBA32UI,this.kvWidth()*Math.ceil(e/n),Math.min(e,n))}scoreRows(e=A.q6Expanded>0||this.headChoice?.expanded===!0){if(A.scoreRows>0)return A.scoreRows;let n=Math.min(s2,Math.max(ud,this.baseBatch/4));return e?Math.max(ud,n/2):n}scoreMemorySavings(e){let n=Math.min(this.capacity,this.scoreRows(!1))-Math.min(this.capacity,this.scoreRows(e)),i=Math.min(A.scoreTexels,Math.ceil(this.contextLength/4));return n*this.config.numHeads*i*16}resizeScoreBuffers(){let e=this.buffers.scores[0];if(!e)return;let n=this.headGroup(),i=this.config.numHeads/n*Math.min(this.capacity,this.scoreRows()),r=!(A.q6Expanded>=0?A.q6Expanded>0:this.headChoice?.expanded===!0)&&this.mrt.chunks&&this.gpu.canRender(new Array(n).fill(q.RGBA16F))?q.RGBA16F:q.RGBA32F;if(!(e.height===i&&e.internal===r)){for(let o of this.buffers.scores)this.gpu.delete(o);this.buffers.scores=Array.from({length:n},()=>this.gpu.texture(r,e.width,i))}}growScoreBuffers(e,n,i){let s=this.buffers.scores,r=s[0];if(r&&r.width>=e&&r.height>=n)return s;let o=this.gpu.limits.maxTextureSize,a=Math.max(e,Math.min(Math.ceil(e/64)*64,o),r?.width??0),u=Math.max(n,Math.min(Math.ceil(n/64)*64,o),r?.height??0);for(let c of s)this.gpu.delete(c);return this.buffers.scores=Array.from({length:i},()=>this.gpu.texture(q.RGBA32F,a,u))}async reserve(e){if(e<=this.kvPositions)return;let n=2**this.kvShift,i=A.kvStep,s=Math.min(this.contextLength,i>0?e:Math.max(e,2*this.kvPositions));s=s>n?Math.ceil(s/n)*n:i>0?Math.min(n,Math.ceil(s/i)*i):2**Math.ceil(Math.log2(s));let r=this.gpu.activePhase;this.gpu.setPhase("load");let o=Math.max(1,Math.floor(this.gpu.readsPerSlice/Math.max(1,A.submissionReads))),a=0;try{for(let u of this.layers){let c=u.attention;if(!c||c.ring)continue;let h=this.kvTexture(s);try{this.gpu.run({name:"grow",program:this.gpu.program(ds),inputs:{uX:c.kv},uniforms:{uPos0:{int:0},uRow0:{int:0},uMod:{int:c.kv.height}},output:h,rect:{x:0,y:0,width:c.kv.width,height:c.kv.height}})}catch(l){throw this.gpu.delete(h),l}this.gpu.delete(c.kv),c.kv=h,this.gpu.readsPerSlice>0&&++a>=o&&(await this.gpu.pace(1,!0),a=0)}if(this.gpu.readsPerSlice>0&&await this.gpu.pace(0,!0),this.gpu.outOfMemory())throw new ae("Out of memory.")}catch(u){throw this.gpu.isLost||this.reset(),new ae(`The GPU couldn't grow the cache to ${s} tokens (${u instanceof Error?u.message:String(u)}). Start a new session to keep going.`)}finally{this.gpu.setPhase(r)}this.kvPositions=s}async preparePrompt(e){if(!Number.isInteger(e)||e<this.position||e>this.contextLength)throw new Error(`Invalid prompt cache end: ${e}.`);e-this.position>this.batchSize&&await this.reserve(e)}shrink(){let e=Math.min(cd,2**this.kvShift);if(!(this.kvPositions<=e)){for(let n of this.layers){let i=n.attention;!i||i.ring||(this.gpu.delete(i.kv),i.kv=this.kvTexture(e))}this.kvPositions=e}}headGroup(){if(this.group)return this.group;let e=this.config,n=e.numHeads/e.numKvHeads,i=Math.min(n,Math.floor(this.gpu.limits.maxDrawBuffers/3),Math.floor((this.gpu.limits.maxTextureUnits-4)/3));for(;i>1&&(!this.mrt.chunks||n%i||!this.gpu.canRender(new Array(3*i).fill(q.RGBA32F)));)i--;return this.group=i,i}group=0;chunkBuffers(e,n){let i=this.chunkBufs.get(n);if(i&&i[0].height>=e)return i;let s=this.config,r=s.linear?Math.max(e,Math.min(Math.ceil(e/256)*256,this.gpu.limits.maxTextureSize)):Math.max(e,this.scoreRows()*Cl);i?.forEach(a=>this.gpu.delete(a));let o=Array.from({length:3*n},()=>this.gpu.texture(q.RGBA32F,s.numHeads*s.headDim/8/n,r));return this.chunkBufs.set(n,o),o}panelBuffers(e,n,i){let s=this.panelBufs.get(i);if(s&&s[0].width>=e&&s[0].height>=n)return s;let r=Math.max(e,s?.[0].width??0),o=Math.max(n,s?.[0].height??0);s?.forEach(u=>this.gpu.delete(u));let a=Array.from({length:3*i},()=>this.gpu.texture(q.RGBA32F,r,o));return this.panelBufs.set(i,a),a}panelBufs=new Map;vector(e,n=1){return this.gpu.texture(q.RGBA32F,e.length/4/n,n,{format:q.RGBA,type:q.FLOAT,pixels:e})}static fingerprintText(){let e=n=>typeof n=="function"?n.source??n.toString():n instanceof Set?[...n].join(","):Array.isArray(n)?n.map(e).join(`
`):n&&typeof n=="object"?JSON.stringify(n):String(n);return Object.entries(tl).map(([n,i])=>n+e(i)).join(`
`)+Object.entries(_l).map(([n,i])=>n+e(i)).join(`
`)+t.toString()+Xn.toString()+$l.toString()+Sl.toString()+_u.toString()+Nr.toString()+Si.toString()+$u.toString()+Su.toString()+Au.toString()+Or.toString()+`${sd},${rd}`+kn.toString()+Tl.toString()+_n.toString()+Object.entries(Yu).map(([n,i])=>n+e(i)).join(`
`)+e(yp)+e(kp)}static fingerprint=(()=>{let e=t.fingerprintText(),n=2166136261;for(let i=0;i<e.length;i++)n^=e.charCodeAt(i),n=Math.imul(n,16777619);return(n>>>0).toString(16)})();tuned={shortSplit:null,f16Matmul:null,f16Pack:null,flashDecode:null};incumbent=null;tuneReport={};async tune(e=()=>!1,n={}){let i={...this.tuned};this.tuned={shortSplit:null,f16Matmul:i.f16Matmul??null,f16Pack:i.f16Pack??null,flashDecode:null,lanes:null,matvec:null,streamMatvec:i.streamMatvec,submissionReads:i.submissionReads,submissionOverlap:i.submissionOverlap,submissionMs:i.submissionMs,submissionRetime:i.submissionRetime};let s=this.buffers,r=this.layers.find(m=>m.conv)?.conv,o=this.layers.find(m=>m.attention)?.attention,a=this.layers[0],u=async m=>{r&&(await this.matmul(s.normed,r.inProj,s.bcx,m),await this.matmul(s.convOut,r.outProj,s.opOut,m)),o&&(await this.matmul(s.normed,o.qkvg,s.qkvg,m),await this.matmul(s.attnOut,o.o,s.opOut,m)),await this.matmul(s.normed,a.gateUp,s.gateUp,m),await this.matmul(s.act,a.down,s.ffnOut,m)},c=Array.from({length:Math.min(this.batchSize,this.capacity,this.contextLength)},(m,g)=>1e3+g%5e3),h=!1,l=async()=>{h=!0;let m=this.layers,g=this.work;this.work=null,A.tuneLayers>0&&(this.layers=m.slice(0,A.tuneLayers));try{this.reset(),await this.forwardHidden(c)}finally{this.layers=m,this.work=g}};class f extends Error{}let p=async(m,g,w,v=()=>{},x=16)=>{if(e())throw new f;v();for(let R=1;R<g.length;R++)this.tuned[m]=g[R],await w();if(this.tuned[m]=g[0],v(),await this.gpu.finish(),e())throw new f;let k=performance.now();await w(),await this.gpu.finish();let y=Math.max(1,Math.min(16,x,Math.ceil(25/(performance.now()-k))));for(let R=performance.now();!n.alreadyBusy&&performance.now()-R<100;){if(e())throw new f;v();for(let N=0;N<y;N++)await w();await this.gpu.finish()}let b=g.map(()=>[]);for(let R=0;R<2;R++)for(let N=0;N<g.length;N++){let P=R===0?N:g.length-1-N;if(e())throw new f;this.tuned[m]=g[P],v(),await this.gpu.finish();let D=performance.now();for(let M=0;M<y;M++)await w();await this.gpu.finish(),b[P].push(performance.now()-D)}this.tuned[m]=null;let S=b.map(R=>Math.min(...R)),$=Math.max(...b.map(R=>(Math.max(...R)-Math.min(...R))/Math.min(...R))),T=S.indexOf(Math.min(...S));this.tuneReport[`${m}Gain`]=Math.round((1-S[1]/S[0])*1e3)/10,this.tuneReport[`${m}Noise`]=Math.round($*1e3)/10;let O=this.incumbent?.tuned,L=!!O&&m in O,_=O?.[m],E=_==null?0:Math.max(0,g.indexOf(_)),C=T===E||!Ci(b[T],b[E],L?Ms(b):.96),F=g[C?E:T];return F===g[0]?null:F},d;try{let m=Math.min(40,this.capacity),g=this.layerMats().some(_=>_.rgba4)?await p("shortSplit",[A.quadMaxSplit,A.quadMaxSplit===2?4:2],()=>u(m)):i.shortSplit??null;this.tuned.shortSplit=g;let w=this.quadMatmuls&&A.quad>0&&c.length>=A.f16MinRows,v=!n.keepCache,x=this.promptMatmulMeasured?i.f16Matmul:null,k=null;!this.promptMatmulMeasured&&w&&A.f16Matmul>0&&this.f16Mats().some(_=>_.rgba4)&&this.f16Sized()&&(x=v?await p("f16Matmul",[A.f16Matmul,A.f16Matmul>1?1:2],l):void 0),this.tuned.f16Matmul=x??null,this.packingMeasured?k=i.f16Pack:w&&this.usesF16()&&this.f16Scratch()&&(k=v&&!this.h2Weights?await p("f16Pack",[A.f16Pack&3,(A.f16Pack&3)===3?this.activationCopyFits()?0:1:3],l):void 0),this.tuned.f16Pack=k??null,h&&this.reset();let y=this.layers.find(_=>_.attention&&_.type!=="sliding_attention"),b=Math.min(4096,this.contextLength),S=null;if(y?.attention&&this.mrt.chunks&&A.attendChunkTexels>0&&b>4*A.flashPast){let _=this.kvTexture(b),E={...y.attention,kv:_};try{S=await p("flashDecode",[A.flashDecode,A.flashDecode>0?0:1],()=>this.attention(E,y.type,1,b-1,0,this.buffers.qkvg))}finally{this.gpu.delete(_)}}let $=()=>{h=!0,this.reset()},T=!this.gpu.sharesLoops||A.lanes<0?null:v?await p("lanes",[A.lanes,A.lanes>0?0:32768],async()=>{this.gpu.coopThreads=Math.max(0,this.tuned.lanes??A.lanes),this.tuned.matvec=this.gpu.coopThreads>0&&this.layers.some(_=>_.gateUp.stored)?1:0,await this.forwardHidden([1e3])},$,this.contextLength):i.lanes??null;this.gpu.coopThreads=Math.max(0,T??A.lanes);let O=this.layers.some(_=>_.gateUp.stored),L=A.bufferPairs>=0||!O?null:(T??A.lanes)<=0?0:v?await p("matvec",[1,0],()=>this.forwardHidden([1e3]),$,this.contextLength)??1:i.matvec??0;h&&this.reset(),d={matvec:L,shortSplit:g,f16Matmul:x,f16Pack:k,flashDecode:S,lanes:T,flashDecodeFrom:S==null?void 0:b,streamMatvec:i.streamMatvec,submissionReads:i.submissionReads,submissionOverlap:i.submissionOverlap,submissionWindow:i.submissionWindow,submissionMs:i.submissionMs,submissionRetime:i.submissionRetime,rmsParts:i.rmsParts}}catch(m){if(this.tuned=i,h&&this.reset(),this.f16Trim(),m instanceof f)return null;throw m}return this.tuned=d,this.f16Trim(),d}preferLayout=null;loadMs={reading:0,uploading:0,pacing:0,convert:0,scratch:0,packing:0,matvec:0};rgba4Layers=!0;layoutChoice=null;async chooseLayout(e){let n=(this.config.linear!==void 0||this.config.layerTypes.includes("conv"))&&this.quadMatmuls&&A.quad>0&&A.f16Matmul>0&&this.contextLength>=A.f16MinRows;if(e.bits!==4||A.layerRgba4>=0||this.preferLayout||n){this.rgba4Layers=A.layerRgba4>=0?A.layerRgba4!==0:this.preferLayout?this.preferLayout==="rgba4":e.bits!==4||!n,this.layoutChoice={layout:this.rgba4Layers?"rgba4":"bytes",rgba4Ms:NaN,bytesMs:NaN};return}let i=performance.now(),s=[!0,!1].map(m=>{let g=this.allocateMatrix(e.N,e.K,4,!!e.zeros||!!e.zeroHalves,m,!0,!1,!!e.zeroHalves);return this.writeMatrix(g,e,0),g});this.gpu.write(this.buffers.normed,{x:0,y:0,width:e.K/8,height:1},{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:new Uint32Array(e.K/2).fill(1006647296)});let r=Math.ceil(e.N/4/64),o=Math.max(1,Math.min(A.maxSplit,e.K/32)),a=Array.from({length:2},()=>this.gpu.texture(q.RGBA32F,r,o)),u=this.gpu.program(`#version 300 es
precision highp float;precision highp int;uniform sampler2D uX,uPrev;uniform int uWidth;out vec4 o;
void main(){ivec2 p=ivec2(gl_FragCoord.xy);vec4 s=texelFetch(uPrev,p,0)*0.5;for(int i=0;i<64;i++){int x=p.x*64+i;if(x<uWidth)s+=texelFetch(uX,ivec2(x,p.y),0);}o=s;}`),c=1,h=async m=>{c=this.splitPartials(this.buffers.normed,m,1),this.gpu.run({program:u,inputs:{uX:this.buffers.partial,uPrev:a[0]},uniforms:{uWidth:{int:m.groups}},output:a[1],rect:{x:0,y:0,width:r,height:c},work:64}),a.reverse(),await this.gpu.pace(1,!0)},l=()=>this.gpu.read(a[0],{x:0,y:0,width:r,height:c}),f=[1/0,1/0],p=[[],[]],d;try{for(let m of s)await h(m);await l();for(let m=0;m<2;m++)for(let g of m%2?[1,0]:[0,1]){let w=performance.now();for(let x=0;x<8;x++)await h(s[g]);await l();let v=(performance.now()-w)/8;p[g].push(v),f[g]=Math.min(f[g],v)}p[0].every((m,g)=>m<p[1][g]*.95)&&(d=await this.layoutPrefill(s))}finally{for(let m of s)for(let g of[m.quants,m.scales,m.zeros,m.stored])g&&this.gpu.delete(g);for(let m of a)this.gpu.delete(m)}this.rgba4Layers=!!d&&d.rgba4<d.bytes*.98&&p[0].every((m,g)=>m<p[1][g]*.95),this.layoutChoice={layout:this.rgba4Layers?"rgba4":"bytes",rgba4Ms:f[0],bytesMs:f[1],rgba4PrefillMs:d?.rgba4,bytesPrefillMs:d?.bytes,ms:performance.now()-i}}async layoutPrefill(e){let n=Math.min(this.batchSize,this.contextLength);if(!this.quadMatmuls||n<A.f16MinRows||!this.quads.has(this.buffers.gateUp.id))return{rgba4:1,bytes:1};let i=e[0],s=Object.create(t.prototype);Object.assign(s,this,{layers:[{gateUp:i,down:{...i,N:i.K,K:i.N/2,blocks:i.N/2/32,groups:i.K/4}}],tuned:{...this.tuned},f16:null,f16Kept:new Map,legacyF16:null}),this.gpu.write(this.buffers.normed,{x:0,y:0,width:i.K/8,height:n},{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:new Uint32Array(i.K/2*n).fill(1006647296)});let r=[{layout:1,mode:1,pack:3},...this.gpu.canRender([q.RGBA16F])?[{layout:1,mode:1,pack:0}]:[],{layout:0,mode:1,pack:3},{layout:0,mode:2,pack:3}],o=r.map(()=>[]),a=async(u,c=n)=>{let h=r[u],l=e[h.layout];s.layers[0].gateUp=l,s.rgba4Layers=h.layout===0,s.tuned.f16Matmul=h.mode,s.tuned.f16Pack=h.pack;let f=this.buffers.gateUp;await s.matmul(this.buffers.normed,l,f,c),this.gpu.run({name:"layout-checksum",program:this.gpu.program(s.readPair(Ei("pair"),"uX",f)),inputs:{uX:f,...s.quadInputs("uX",f)},uniforms:{uTexels:{int:l.N/4},uChunk:{int:Math.ceil(l.N/4/st)},uSplitIn:{int:0},...s.pairIn(f)},output:this.buffers.rms,rect:{x:0,y:0,width:st,height:c}}),await this.gpu.read(this.buffers.rms,{x:0,y:0,width:st,height:c})};try{for(let c=0;c<r.length;c++)await a(c,Math.min(n,Math.max(64,A.f16MinRows)));for(let c=0;c<r.length;c++){let h=performance.now();await a(c),o[c].push(performance.now()-h)}let u=c=>Math.min(...r.flatMap((h,l)=>h.layout===c?o[l]:[]));return{rgba4:u(0),bytes:u(1)}}finally{let u=new Set;for(let c of[s.f16,...s.f16Kept.values()])if(c){c.w&&u.add(c.w),c.wh2&&u.add(c.wh2);for(let h of c.a??[])u.add(h)}for(let c of u)this.gpu.delete(c)}}scalesOf(e,n){return e.packed?Kc(n):n}matrix(e){let n=this.allocateMatrix(e.N,e.K,e.bits,!!e.zeros||!!e.zeroHalves,e.bits===4&&this.rgba4Layers,!0,!1,!!e.zeroHalves);return this.writeMatrix(n,e,0),this.storeQuants(n),n}fitsRgba4(e,n){let i=this.gpu.limits.maxTextureSize;return Math.ceil(e/4/i)*(n/32)*32<=i}allocateMatrix(e,n,i,s,r=!1,o=!1,a=!1,u=!1){let c=this.gpu.limits.maxTextureSize;if(u&&!(o&&i===4&&(r||this.bytes&&!a)))throw new ae("Fractional zero points are for 4-bit layer matrices in RGBA4 or byte texels.");if(r){let L=o&&s&&(A.packZeros>0||u),_=n/32,E=e/4,C=_*32,F=Math.ceil(E/c),R=Math.ceil(E/F);if(F*C>c)throw new ae(`A ${e}\xD7${n} matrix doesn't fit in this GPU's textures.`);return{N:e,K:n,bits:i,bytes:!1,unorm:!1,packed:L,rgba4:!0,blocks:_,groups:E,rowsPerColumn:R,rowTexels:C,quants:this.gpu.texture(q.RGBA4,F*C,R),scales:this.gpu.texture(L?q.RGBA32UI:q.RGBA16F,F*_,R),zeros:s&&!L?this.gpu.texture(q.RGBA8UI,F*_,R):null}}if(i===6&&!o&&(A.q6Split>0||A.q6Split<0&&this.headChoice?.q6Split===!0)&&!("nativeProgram"in this.gpu)&&!(A.q6Expanded>0||A.q6Expanded<0&&this.headChoice?.expanded)){let L=this.q6SplitMatrix(e,n);if(L)return L}let h=n/(i===6?256:32),l=e/4,f=Math.ceil(l/c),p=i===6?52:i===4?4:8,d=i===6?A.q6Words<=0:!a&&this.bytes&&f*h*4*p<=c,m=i===6&&(A.q6Expanded>0||A.q6Expanded<0&&this.headChoice?.expanded)&&f*n<=c,g=m&&A.nativeExpanded>0&&this.nativeHeadOn&&!this.gpu.slowZeroFill,w=m?g?16:64:d?p:p/4,v=h*4*w,x=o&&d&&i===4&&A.unormBytes>0,k=o&&d&&i===4&&s&&(A.packZeros>0||u);if(u&&!k)throw new ae(`A ${e}\xD7${n} matrix with fractional zero points doesn't fit this GPU's byte texels.`);let y=m?g?q.RGBA32UI:q.RGBA8:d?i===8?q.RGBA8I:x?q.RGBA8:q.RGBA8UI:q.RGBA32UI,b=Math.ceil(l/f),S=i===6&&!d&&!m&&A.q6Order>0&&this.nativeHeadOn&&!this.gpu.slowZeroFill;if(f*v>c)throw new ae(`A ${e}\xD7${n} matrix doesn't fit in this GPU's textures.`);let $=!o&&i===6&&this.gpu.readsPerSlice>0&&this.gpu.slowZeroFill?A.embeddingPanelRows:0,T=$>0?Math.ceil(b/$):1,O=T>1&&T+4<=this.gpu.limits.maxTextureUnits?new Array(T):void 0;return O&&(O[0]=this.gpu.texture(y,f*v,Math.min($,b))),{N:e,K:n,bits:i,bytes:d,unorm:x,packed:k,rgba4:!1,blocks:h,groups:l,rowsPerColumn:b,rowTexels:v,quants:O?.[0]??this.gpu.texture(y,f*v,b),...O&&{quantPanels:O},...m&&{q6Expanded:!0},...S&&{q6Ordered:!0},...g&&{q6ExpandedWords:!0},scales:this.gpu.texture(k?q.RGBA32UI:q.RGBA16F,f*h,b),zeros:s&&!k?this.gpu.texture(q.RGBA8UI,f*h,b):null}}matvecReport=[];async chooseMatvec(){if(A.streamMatvec>=0||this.tuned.streamMatvec!==void 0)return;let e=this.layers[0];if(e.gateUp.rgba4||!e.gateUp.bytes){this.tuned.streamMatvec=!1;return}let n=this.buffers,i=this.tuned.streamMatvec,s=this.gpu.texture(q.RGBA32F,Math.ceil(n.partial.width/64),n.partial.height),r=this.gpu.program(`#version 300 es
precision highp float;precision highp int;uniform sampler2D uX;uniform int uWidth;out vec4 o;
void main(){ivec2 p=ivec2(gl_FragCoord.xy);vec4 a=vec4(0);for(int i=0;i<64;i++){int x=p.x*64+i;if(x<uWidth)a+=texelFetch(uX,ivec2(x,p.y),0);}o=a;}`),o=[[],[]],a=async u=>{this.tuned.streamMatvec=u===1;for(let c of[e.gateUp,e.down]){let h=this.splitPartials(c===e.down?n.act:n.normed,c,1),l={x:0,y:0,width:Math.ceil(c.groups/64),height:h};this.gpu.run({program:r,inputs:{uX:n.partial},uniforms:{uWidth:{int:c.groups}},output:s,rect:l}),await this.gpu.read(s,l)}};try{await a(0),await a(1);for(let c=0;c<2;c++)for(let h=0;h<2;h++){let l=c?1-h:h,f=performance.now();for(let p=0;p<2;p++)await a(l);o[l].push((performance.now()-f)/2)}this.matvecReport=o.map((c,h)=>({stream:h===1,ms:Math.min(...c)}));let u=this.incumbent?.tuned?.streamMatvec;this.tuned.streamMatvec=u==null?this.matvecReport[1].ms<this.matvecReport[0].ms*.94:u?!Ci(o[0],o[1],Ms(o)):Ci(o[1],o[0],Ms(o))}catch(u){throw this.tuned.streamMatvec=i,u}finally{this.gpu.delete(s)}}expandedUpload=new Uint8Array(0);embeddingSamples=new Map;finalNormValues=null;repackUpload=new Uint32Array(0);q4Repack=void 0;uploads=new Uint32Array(0);uploadScratch(e){return this.uploads.length<e&&(this.uploads=new Uint32Array(e)),this.uploads.subarray(0,e)}embeddingRows=0;rmsReport=[];packingMeasured=!1;promptMatmulMeasured=!1;packingReport=[];legacyF16=null;legacyF16Layout(){if(this.legacyF16)return this.legacyF16;let e=this.f16Mats(),n=this.gpu.limits.maxTextureSize;if(!e.length)return{bytes:0,kMax:0,half:!1};let i=1/0;for(let s=n&-4;s>=64;s=s>>1&-4){let r=Math.max(...e.map(o=>Math.ceil(o.N/s)*(o.K/4)));r<=n&&(i=Math.min(i,r*s*8))}return this.legacyF16={bytes:i,kMax:Math.max(0,...e.map(s=>s.K)),half:this.gpu.canRender([q.RGBA16F])}}headGrowthBytes(e=this.config.hiddenSize){let n=Math.ceil((this.embeddingRows||this.config.vocabSize)/4/this.gpu.limits.maxTextureSize);return n*Math.ceil((this.embeddingRows||this.config.vocabSize)/4/n)*4*(e/256)*48}byteF16Budget(e=A.q6Expanded>=0?A.q6Expanded>0:this.headChoice?.expanded===!0){let n=this.legacyF16Layout(),i=n.half&&(A.f16Pack<0||!(A.f16Pack&1)),s=n.kMax/4*this.capacity*8,r=n.bytes+(i?2*s:0)+this.residualMemorySavings()+this.scoreMemorySavings(e),o=i?Math.max(1,A.f16ActivationBuffers)*s:0,a=e?this.headGrowthBytes():0,u=A.f16ScratchBytesMiB<0?$u(n.bytes,r-n.bytes,o,a,n.kMax*128):A.f16ScratchBytesMiB>0?A.f16ScratchBytesMiB*2**20:n.bytes;return{previous:r,activation:o,next:u,extra:a}}residualMemorySavings(){return this.capacity<=2*he?0:2*(this.config.hiddenSize/4+st+this.config.hiddenSize/8)*(this.capacity-2*he)*16}activationCopyFits(){let e=this.f16Sized();if(!e)return!1;let n=this.gpu.limits.maxTextureSize,i=this.rgba4Layers?A.f16ScratchMiB*2**20+this.residualMemorySavings():this.byteF16Budget().previous,s=Math.ceil(this.embedding.N/4/n),r=s*Math.ceil(this.embedding.N/4/s)*4,o=this.embedding.q6Expanded?r*(this.embedding.K/256)*48:0,a=Math.max(1,Math.min(this.q6HeadSplit,4,this.embedding.blocks)),u=Math.max(1,Math.min(this.headChoice?.split??this.q6HeadSplit,4,this.embedding.blocks)),c=o+Math.max(0,Si(u,this.headRowsAtLoad,this.logitRows,Se)-Si(a,this.headRowsAtLoad,this.logitRows,Se)),h=Math.max(1,A.f16ActivationBuffers)*(e.kMax/4)*this.capacity*8;return Nr(c,i,e.width*e.hd*8,h)}async choosePromptPacking(e){if(e?.throwIfAborted(),this.h2Weights=this.layerMats().some(y=>y.bits===8&&!!y.stored),!this.quadMatmuls)return;let n=this.layerMats().some(y=>y.rgba4),i=!!this.tuned.submissionRetime&&this.tuned.f16Pack!=null&&(!n||this.tuned.f16Matmul!=null);if(!i&&this.tuned.f16Pack!=null&&(!n||this.tuned.f16Matmul!==void 0)){this.packingMeasured=!0,this.promptMatmulMeasured=n;return}if(!n&&A.f16Pack>=0){this.tuned.f16Pack=A.f16Pack&3,this.packingMeasured=!0;return}if(!n&&!this.usesF16())return;let s=Math.min(this.contextLength,this.batchSize,A.packingProbeRows>0?Math.max(A.f16MinRows,A.packingProbeRows):1/0);if(s<Math.max(he+1,A.f16MinRows))return;let r=i?[{pack:this.tuned.f16Pack,...n&&{matmul:this.tuned.f16Matmul}}]:n?[{pack:A.f16Pack>=0?A.f16Pack&3:3,matmul:A.f16Matmul}]:this.h2Weights?[{pack:3}]:this.activationCopyFits()?[{pack:3},{pack:0}]:[{pack:3},{pack:1}];if(!i&&n&&A.f16Matmul>0){let y=A.f16Matmul===2?1:2;r.push({pack:r[0].pack,matmul:y})}if(r.length===1&&!i&&!this.h2Weights)return;let o=this.layers,a=this.tuned.f16Pack,u=this.tuned.f16Matmul,c=this.tuned.rmsParts,h=this.gpu.activePhase,l=this.tuned.submissionReads??A.submissionReads,f=Math.max(l,2**29),p=!0,d=!1,m=0,g=r.map(()=>[]),w=r.map(()=>[]),v=new Set;this.layers=n?o.slice(0,A.tuneLayers>0?A.tuneLayers:o.length):o.filter(y=>{let b=y.conv?"conv":y.linear?"linear":"attention";return v.has(b)?!1:(v.add(b),!0)}),this.work=null,this.gpu.configurePacing(l,A.submissionMs);let x=y=>{this.tuned.f16Pack=r[y].pack,this.f16Trim(),this.f16Scratch()},k=async(y,b=s)=>{e?.throwIfAborted(),x(y),n&&(this.tuned.f16Matmul=r[y].matmul),this.gpu.resetPacing(!0),this.gpu.primePresentation(d&&p?this.gpu.presentationAdvice.cap:A.presentationFrames,d?f:l,d&&p),this.gpu.setPhase("load"),this.reset();let S=Array.from({length:b},(T,O)=>(O*7919+13)%this.config.vocabSize);await this.forwardHidden(S,{fullRows:!0}),e?.throwIfAborted();let $=Math.ceil(this.config.hiddenSize/4/64);await this.gpu.runAsync({program:this.gpu.program(`#version 300 es
precision highp float;precision highp int;uniform sampler2D uX;uniform int uWidth;out vec4 o;
void main(){ivec2 p=ivec2(gl_FragCoord.xy);vec4 a=vec4(0);for(int i=0;i<64;i++){int x=p.x*64+i;if(x<uWidth)a+=texelFetch(uX,ivec2(x,p.y),0);}o=a;}`),inputs:{uX:this.buffers.residual[0]},uniforms:{uWidth:{int:this.config.hiddenSize/4}},output:this.buffers.rms,rect:{x:0,y:0,width:$,height:b},work:64}),await this.gpu.read(this.buffers.rms,{x:0,y:0,width:$,height:b}),e?.throwIfAborted(),d&&(this.gpu.readsPerSlice<f||!this.gpu.presentationAdvice.relaxation||this.gpu.presentationAdvice.window<this.gpu.presentationAdvice.cap)&&(m++,(m>=2||!this.gpu.presentationAdvice.relaxation)&&(f=l,p=!1))};try{for(let N=0;N<r.length;N++)await k(N,Math.min(s,Math.max(64,A.f16MinRows)));let y=r.map(()=>NaN),b=Math.min(s,Math.max(64,A.f16MinRows)),S=async N=>{x(N);let P=performance.now(),D=this.gpu.submittedWork,M=this.gpu.compiled?.count??0;return await k(N),g[N].push(performance.now()-P),w[N].push(this.gpu.submittedWork-D),(this.gpu.compiled?.count??0)!==M};d=!0;let $=!1;for(let N=0;N<r.length;N++)$=await S(N)||$;let T=-1;if($){d=!1;for(let N=0;N<r.length;N++)await k(N);f=Math.max(l,2**29),p=!0,m=0;for(let N of g)N.length=0;for(let N of w)N.length=0;d=!0;for(let N=0;N<r.length;N++)await S(N)}else if(r.length===2&&b<s){let N=g[1][0]<g[0][0]?1:0,P=1-N;if(g[N][0]<g[P][0]*.8){let D=!1;for(let M=r.length-1;M>=0;M--){let I=performance.now(),B=this.gpu.compiled?.count??0;await k(M,b),y[M]=performance.now()-I,D||=(this.gpu.compiled?.count??0)!==B}!D&&y[N]<y[P]*.9&&(T=N)}}if(T<0){for(let D=r.length-1;D>=0;D--)await S(D);let N=()=>g.reduce((D,M)=>D+M.reduce((I,B)=>I+B,0),0),P=()=>g.reduce((D,M)=>D+M[M.length-1],0);for(;g[0].length<rd&&N()+P()<=sd;){let D=g[0].length%2===0;for(let M=0;M<r.length;M++)await S(D?M:r.length-1-M)}}this.packingReport=r.map((N,P)=>({...N,rows:s,ms:Math.min(...g[P]),rounds:g[P].map(D=>Math.round(D*10)/10),...Number.isFinite(y[P])&&{verificationRows:b,verificationMs:y[P]}}));let O=this.incumbent?.tuned,L=O?.f16Pack==null?0:Math.max(0,r.findIndex(N=>N.pack===O.f16Pack&&(!n||N.matmul===O.f16Matmul))),_=Zy(g),E=O?.f16Pack==null?.98:Ms(_),F=this.packingReport.filter((N,P)=>P===L||(T>=0?P===T&&(O?.f16Pack==null||Ci(_[P],_[L],E)):Ci(_[P],_[L],E))).reduce((N,P)=>P.ms<N.ms?P:N),R=this.packingReport.indexOf(F);this.tuned.f16Pack=r[R].pack,n&&(this.tuned.f16Matmul=r[R].matmul),this.tuned.rmsParts=this.parts,this.tuned.submissionOverlap=p?f:0,this.tuned.submissionWindow=p?Au(A.presentationFrames,this.gpu.presentationAdvice.cap,this.packingReport[R].ms,this.gpu.expectedFrameMs):A.presentationFrames,this.tuned.submissionReads=Su(A.submissionReads,Math.min(...w[R]),this.packingReport[R].ms,this.gpu.expectedFrameMs),this.tuned.submissionMs=this.packingReport[R].ms,this.tuned.submissionRetime=p&&this.packingReport[R].ms>this.gpu.expectedFrameMs*2?1:0,this.packingMeasured=!0,this.promptMatmulMeasured=n}catch(y){throw this.tuned.f16Pack=a,this.tuned.f16Matmul=u,this.tuned.rmsParts=c,y}finally{this.layers=o,this.work=null,this.reset(),this.gpu.configurePacing(this.tuned.submissionReads??l,A.submissionMs),this.gpu.setPhase(h),this.f16Trim()}}headChoice=null;headReport=[];canExpandHead(e,n=this.q6HeadSplit,i=!0){if(this.rgba4Layers||!this.quadMatmuls||!this.usesF16())return!1;let s=this.gpu.limits.maxTextureSize,r=this.f16Mats();if(Math.ceil((this.embeddingRows||this.config.vocabSize)/4/s)*e>s||!r.length)return!1;let a=this.byteF16Budget(i),{previous:u,activation:c,next:h}=a,l=i?this.headGrowthBytes(e):0,f=Math.max(1,Math.min(this.q6HeadSplit,4,e/256)),p=Math.max(1,Math.min(n,4,e/256)),d=Math.max(0,Si(p,this.headRowsAtLoad,this.logitRows,Se)-Si(f,this.headRowsAtLoad,this.logitRows,Se));return Nr(l+d,u,h,c)}async chooseHead(e){if(Math.ceil((this.embeddingRows||this.config.vocabSize)/4/this.gpu.limits.maxTextureSize)*e.K>this.gpu.limits.maxTextureSize){this.headChoice={expanded:!1,split:this.q6HeadSplit};return}let n=Math.max(1,Math.ceil((this.q6SplitTimed()?32768:8192)/e.N)),i={...e,N:e.N*n},s=this.embedding,r=this.headScratch,o=this.config.vocabSize,a=this.headScaled,u=[],c=Math.max(1,Math.min(this.q6HeadSplit,4,e.K/256)),h=[{expanded:!1,split:c},...this.q6SplitTimed()?[{expanded:!1,split:c,q6Split:!0}]:[],{expanded:!0,split:c}].filter(d=>!d.expanded||this.canExpandHead(e.K,d.split,!0)),l=[],f=this.gpu.activePhase,p=this.tuned.submissionReads??A.submissionReads;try{this.gpu.setPhase("decode"),this.gpu.configurePacing(0,A.submissionMs);let d=this.buffers.lastNormed,m=new Uint32Array(d.width*4);for(let $=0;$<m.length;$++)m[$]=12288|$*17&1023|(12288|$*31&1023|($&1?32768:0))<<16;this.gpu.write(d,{x:0,y:0,width:d.width,height:1},{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:m});for(let $=0;$<h.length;$++){this.headChoice=h[$];let T=this.allocateMatrix(i.N,i.K,6,!1);if(h[$].q6Split&&!T.q6Split){for(let O of this.matrixTextures(T))this.gpu.delete(O);h.splice($--,1);continue}for(let O=0;O<n;O++)this.writeMatrix(T,e,O*e.N);this.gpu.slowZeroFill&&!T.q6Split&&(T.quantPanels??=[T.quants]),u.push(T),await this.gpu.pace(0,!0)}l=h.map(()=>[]),this.config.vocabSize=i.N,this.headScaled=!1,this.setSeen([],i.N);let g=async $=>{this.headChoice=h[$],this.gpu.setPhase("decode"),this.embedding=u[$],await this.head(0,1)};for(let $=0;$<h.length;$++)await g($);let w=()=>l.map($=>Math.min(...$)).sort(($,T)=>$-T),v=this.q6SplitTimed()?12:3;for(let $=0;$<Yy;$++){if($>=(this.incumbent?.head?3:2)){let[T,O]=w();if(!(h.length>1&&O<T*Xy))break}for(let T=0;T<h.length;T++){let O=$%2?h.length-1-T:T;await this.gpu.finish();let L=performance.now();for(let _=0;_<v;_++)await g(O);await this.gpu.finish(),l[O].push((performance.now()-L)/v)}}this.headReport=h.map(($,T)=>({...$,ms:Math.min(...l[T])}));let x=this.headReport.reduce(($,T)=>T.ms<$.ms?T:$),k=x,y=this.headReport[0],b=this.incumbent?.head,S=b&&(b.q6Split!==void 0||!this.q6SplitTimed())?h.findIndex($=>$.expanded===b.expanded&&$.split===b.split&&!!$.q6Split==!!b.q6Split):-1;if(S>=0){let $=this.headReport.indexOf(x),T=$===S||!Ci(l[$],l[S],Ms(l)),O=h[T?S:$];this.headChoice={expanded:O.expanded,split:O.split,...this.q6SplitTimed()&&{q6Split:!!O.q6Split}}}else this.headChoice=k.ms<y.ms*(k.expanded&&this.nativeHeadOn&&A.nativeExpanded>0?Jy:.94)?{expanded:k.expanded,split:k.split,...this.q6SplitTimed()&&{q6Split:!!k.q6Split}}:{expanded:!1,split:c,...this.q6SplitTimed()&&{q6Split:!1}}}finally{this.gpu.configurePacing(p,A.submissionMs),this.gpu.setPhase(f),this.embedding=s,this.headScratch!==r&&(this.headScratch&&this.gpu.delete(this.headScratch),this.headScratch=r),this.config.vocabSize=o,this.headScaled=a;for(let d of u)for(let m of this.matrixTextures(d))this.gpu.delete(m)}}weightSource(e,n){return e.quantPanels?$l(n,e.quantPanels[0].height,e.quantPanels.length,!!e.q6Expanded):n}headWeightSource(e,n){if(!e.quantPanels)return n;e.q6Expanded&&(n=n.replace("texelFetch(s,p,0)","texelFetch(s,p-ivec2(0,uWeightRow0),0)").replace("vec4 q6bytes(",`uniform int uWeightRow0;
vec4 q6bytes(`));let i=`
${e.q6Expanded?"":"uniform int uWeightRow0;"}
${e.q6Expanded?"vec4":"uvec4"} weightTexel(ivec2 p, int level) { return texelFetch(uW, p - ivec2(0, uWeightRow0), level); }
`;return n.replaceAll("texelFetch(uW,","weightTexel(").replace(e.q6Expanded?"uniform sampler2D uW;":"uniform usampler2D uW;",`${e.q6Expanded?"uniform sampler2D uW;":"uniform usampler2D uW;"}${i}`)}async weightHead(e,n,i,s){if(!e.quantPanels)return this.gpu.runAsync(n,Math.max(1,this.logitRows/4));for(let{panel:r,row0:o,rect:a}of Sl({groups:e.groups,rowsPerColumn:e.rowsPerColumn,panelRows:e.quantPanels[0].height,heights:e.quantPanels.map(u=>u.height),planes:s*i,logitRows:this.logitRows,width:Se}))await this.gpu.runAsync({...n,inputs:{...n.inputs,uW:e.quantPanels[r]},uniforms:{...n.uniforms,uWeightRow0:{int:o}},rect:a,work:Math.max(1,A.submissionReads)/(Math.max(1,A.headPaceRows)*Se)})}weightInputs(e){return Object.fromEntries((e.quantPanels??[e.quants]).map((n,i)=>[i?`uWP${i}`:"uW",n]))}q6SplitMatrix(e,n){let i=this.gpu.limits.maxTextureSize,s=n/256,r=s*256,o=e/4,a=Math.floor(i/r);if(a<1||!Number.isInteger(s))return null;let u=Math.ceil(o/i),c=Math.ceil(o/u),h=[];for(let l=0;l<u;l+=a){let f=Math.min(a,u-l);h.push({low:this.gpu.texture(q.RGBA4,f*r,c),high:this.gpu.texture(q.RGBA4,f*s*128,c),d:this.gpu.texture(q.RGBA16F,f*s,c),sub:this.gpu.texture(q.RGBA32UI,f*s*4,c),cols:f})}return{N:e,K:n,bits:6,bytes:!1,unorm:!1,packed:!1,rgba4:!1,blocks:s,groups:o,rowsPerColumn:c,rowTexels:r,quants:h[0].low,scales:h[0].d,zeros:null,q6Split:{parts:h,colsPerPart:a}}}q6SplitTimed(){return A.q6Split<0&&!("nativeProgram"in this.gpu)}matrixTextures(e){return e.q6Split?e.q6Split.parts.flatMap(n=>[n.low,n.high,n.d,n.sub]):[...e.quantPanels??[e.quants],e.scales,...e.zeros?[e.zeros]:[],...e.stored?[e.stored]:[]]}writeQ6Split(e,n,i){let s=e.q6Split,r=e.blocks,o=i/4,a=n.N/4;for(let u=o;u<o+a;){let c=Math.floor(u/e.rowsPerColumn),h=u-c*e.rowsPerColumn,l=s.parts[Math.floor(c/s.colsPerPart)],f=c%s.colsPerPart,p=Math.min(o+a-u,e.rowsPerColumn-h),d=u-o,m=performance.now();this.q6SplitWasm===void 0&&(this.q6SplitWasm=Zp());let g,w,v;this.q6SplitWasm?{low:g,high:w,sub:v}=this.q6SplitWasm(n,d,p):(g=new Uint16Array(this.uploadScratch(p*r*256>>1).buffer,0,p*r*256),w=this.q6High.length>=p*r*128?this.q6High:this.q6High=new Uint16Array(p*r*128),v=this.q6Sub.length>=p*r*16?this.q6Sub:this.q6Sub=new Uint32Array(p*r*16),Jp(n,d,p,g,w,v)),this.loadMs.convert+=performance.now()-m,this.gpu.write(l.low,{x:f*r*256,y:h,width:r*256,height:p},{format:q.RGBA,type:q.UNSIGNED_SHORT_4_4_4_4,pixels:g.subarray(0,p*r*256)}),this.gpu.write(l.high,{x:f*r*128,y:h,width:r*128,height:p},{format:q.RGBA,type:q.UNSIGNED_SHORT_4_4_4_4,pixels:w.subarray(0,p*r*128)}),this.gpu.write(l.sub,{x:f*r*4,y:h,width:r*4,height:p},{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:v.subarray(0,p*r*16)}),this.gpu.write(l.d,{x:f*r,y:h,width:r,height:p},{format:q.RGBA,type:q.HALF_FLOAT,pixels:n.scales.subarray(d*r*4,(d+p)*r*4)}),u+=p}}q6High=new Uint16Array(0);q6Sub=new Uint32Array(0);q6SplitWasm=void 0;writeMatrix(e,n,i){if(e.q6Split)return this.writeQ6Split(e,n,i);if(n.raw&&!e.rgba4){this.q4Repack===void 0&&(this.q4Repack=jp());let f;if(this.q4Repack)f=this.q4Repack(n.raw,n.N,n.K);else{let p=n.N*n.K/8;this.repackUpload.length<p&&(this.repackUpload=new Uint32Array(p)),f=Gp(n.raw,n.N,n.K,this.repackUpload)}n={...n,quants:f,raw:void 0}}let{blocks:s,rowTexels:r,rowsPerColumn:o}=e,a=i/4,u=n.N/4,c=n.quants.length/u,h=this.buffers?.act,l=e.q6Expanded&&A.q6UploadGpu>0&&h?.internal===q.RGBA32UI&&h.width>=s*52;for(let f=a;f<a+u;){let p=Math.floor(f/o),d=f-p*o,m=e.quantPanels?.[0].height??o,g=Math.floor(d/m);e.quantPanels&&!e.quantPanels[g]&&(e.quantPanels[g]=this.gpu.texture(e.quants.internal,e.quants.width,Math.min(m,o-g*m)));let w=Math.min(a+u-f,o-d,m-d%m,l?h.height:e.q6Expanded?Math.max(1,Math.floor(131072/(s*4*256))):1/0),v=f-a,x=n.quants.subarray(v*c,(v+w)*c);if(l){this.gpu.write(h,{x:0,y:0,width:s*52,height:w},{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:x});let k={x:p*r,y:e.quantPanels?d%m:d,width:r,height:w};this.gpu.run({name:"upload",program:this.gpu.program(e.q6ExpandedWords?fc:hc),inputs:{uNative:h},uniforms:{uX0:{int:k.x},uY0:{int:k.y}},output:e.quantPanels?.[g]??e.quants,rect:k})}else if(e.q6Ordered){let k=this.orderStage=this.orderStage?.width===r?this.orderStage:this.gpu.texture(q.RGBA32UI,r,Math.min(256,o));for(let y=0;y<w;y+=k.height){let b=Math.min(k.height,w-y);this.gpu.write(k,{x:0,y:0,width:r,height:b},{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:x.subarray(y*c,(y+b)*c)});let S={x:p*r,y:d+y,width:r,height:b};this.gpu.run({name:"upload",program:this.gpu.program(bc),inputs:{uNative:k},uniforms:{uX0:{int:S.x},uY0:{int:S.y}},output:e.quants,rect:S}),this.gpu.flush()}}else if(e.q6Expanded){let k=w*s*4*256;this.expandedUpload.length<k&&(this.expandedUpload=new Uint8Array(k));let y=_u(n,v,w,this.expandedUpload);this.gpu.write(e.quantPanels?.[g]??e.quants,{x:p*r,y:e.quantPanels?d%m:d,width:r,height:w},e.q6ExpandedWords?{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:a2(y.quants,w,s)}:{format:q.RGBA,type:q.UNSIGNED_BYTE,pixels:y.quants})}else if(e.rgba4){let k=performance.now(),y=n.raw?Up(n.raw,n.K,v*4,w*4,this.uploadScratch(w*4*s*4)):Tl(x);this.loadMs.convert+=performance.now()-k;try{this.gpu.write(e.quants,{x:p*r,y:d,width:r,height:w},{format:q.RGBA,type:q.UNSIGNED_SHORT_4_4_4_4,pixels:y})}finally{n.raw||Rr(y.buffer)}}else this.gpu.write(e.quantPanels?.[g]??e.quants,{x:p*r,y:e.quantPanels?d%m:d,width:r,height:w},{format:e.unorm?q.RGBA:q.RGBA_INTEGER,type:e.bytes?n.bits===8?q.BYTE:q.UNSIGNED_BYTE:q.UNSIGNED_INT,pixels:e.bytes?n.bits!==8?new Uint8Array(x.buffer,x.byteOffset,x.byteLength):new Int8Array(x.buffer,x.byteOffset,x.byteLength):x});if(e.packed&&(n.zeros||n.zeroHalves)){let k=performance.now(),y=w*s*4,b=v*s*4,S=this.uploadScratch(y),$=n.scales,T=n.zeros,O=n.zeroHalves;if(O)for(let L=0,_=b;L<y;L+=4,_+=4)S[L]=$[_]|$[_+1]<<16,S[L+1]=$[_+2]|$[_+3]<<16,S[L+2]=O[_]|O[_+1]<<16,S[L+3]=O[_+2]|O[_+3]<<16;else if(T)for(let L=0,_=b;L<y;L+=4,_+=4)S[L]=$[_]|$[_+1]<<16,S[L+1]=$[_+2]|$[_+3]<<16,S[L+2]=Co[T[_]]|Co[T[_+1]]<<16,S[L+3]=Co[T[_+2]]|Co[T[_+3]]<<16;this.loadMs.convert+=performance.now()-k,this.gpu.write(e.scales,{x:p*s,y:d,width:s,height:w},{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:S})}else this.gpu.write(e.scales,{x:p*s,y:d,width:s,height:w},{format:q.RGBA,type:q.HALF_FLOAT,pixels:n.scales.subarray(v*s*4,(v+w)*s*4)});e.zeros&&n.zeros&&this.gpu.write(e.zeros,{x:p*s,y:d,width:s,height:w},{format:q.RGBA_INTEGER,type:q.UNSIGNED_BYTE,pixels:n.zeros.subarray(v*s*4,(v+w)*s*4)}),f+=w}}layer(e){let n=this.config,i={type:e.type,operatorNorm:this.vector(e.operatorNorm),...e.postOperatorNorm&&{postOperatorNorm:this.vector(e.postOperatorNorm)},ffnNorm:this.vector(e.ffnNorm),...e.postFfnNorm&&{postFfnNorm:this.vector(e.postFfnNorm)},gateUp:this.matrix(e.gateUp),down:this.matrix(e.down)};if(e.conv){let s=n.convKernel,r=n.hiddenSize,o=new Float32Array(s*r);for(let a=0;a<r;a++)for(let u=0;u<s;u++)o[u*r+a]=e.conv.kernel[a*s+u];i.conv={inProj:this.matrix(e.conv.inProj),outProj:this.matrix(e.conv.outProj),kernel:this.vector(o,s),state:[0,1].map(()=>this.f32(r,this.convRows())),prefixes:this.f32(r,(s-1)*he)}}if(e.linear){let s=this.linDims();if(!s)throw new Error("The model's config has no Gated DeltaNet shapes.");let r=s.l.convKernel,o=s.C,a=new Float32Array(r*o);for(let u=0;u<o;u++)for(let c=0;c<r;c++)a[c*o+u]=e.linear.conv[u*r+c];i.linear={inProj:this.matrix(e.linear.inProj),ba:this.matrix(e.linear.ba),outProj:this.matrix(e.linear.outProj),kernel:this.vector(a,r),convState:[0,1].map(()=>this.f32(o,r-1)),state:[0,1].map(()=>this.f32(s.V,s.l.keyHeadDim)),a:this.vector(e.linear.a),dtBias:this.vector(e.linear.dtBias),norm:this.vector(e.linear.norm),...e.linear.decay&&{decay:this.matrix(e.linear.decay)}}}if(e.latent){let s=n.latent;if(!s)throw new Error("The model's config has no latent attention shapes.");let r=s.keyDim-s.shared,o=(u,c,h)=>this.gpu.texture(q.RGBA16F,c,h,{format:q.RGBA,type:q.HALF_FLOAT,pixels:u}),a=(u,c,h)=>{let l=new Uint16Array(u.length);for(let f=0;f<s.heads;f++)for(let p=0;p<c;p++)l.set(u.subarray((f*c+p)*h,(f*c+p+1)*h),(p*s.heads+f)*h);return l};i.attention={qkvg:this.matrix(e.latent.inProj),o:this.matrix(e.latent.o),qNorm:this.vector(e.latent.qNorm),kNorm:this.vector(e.latent.kvNorm),kv:this.kvTexture(this.kvPositions),ring:0},i.latent={qB:this.matrix(e.latent.qB),kB:o(a(e.latent.kB,s.rank,r),s.heads*r/4,s.rank),vB:o(a(e.latent.vB,s.valueDim,s.rank),s.heads*s.rank/4,s.valueDim)}}if(e.mix){let s=n.streams;if(!s||s.count!==4)throw new Error("The engine mixes four residual streams.");let r=o=>{let a=o.base.length;if(o.fn.N!==20||a!==17)throw new Error("The engine's stream selector has 17 outputs.");let u=new Float32Array(o.fn.N);u.set(o.base);let c=new Float32Array(18*o.fn.N);for(let h=0;h<16;h++)c.set(o.chart.subarray(h*a,(h+1)*a),h*o.fn.N);return c.set(o.chart.subarray(16*a,16*a+16),16*o.fn.N),c.set(o.chart.subarray(16*a+16,16*a+32),17*o.fn.N),{fn:this.matrix(o.fn),base:this.vector(u),chart:this.vector(c,18)}};i.mix={operator:r(e.mix.operator),ffn:r(e.mix.ffn)}}if(e.perLayer&&(i.perLayer={gate:this.matrix(e.perLayer.gate),proj:this.matrix(e.perLayer.proj),norm:this.vector(e.perLayer.norm)}),e.attention){let s=n.numKvHeads*n.headDim,r=n.slidingWindow+this.capacity,o=this.ringCache&&e.type==="sliding_attention"&&r<this.contextLength?r:0;i.attention={qkvg:this.matrix(e.attention.qkvg),o:this.matrix(e.attention.o),qNorm:this.vector(e.attention.qNorm),kNorm:this.vector(e.attention.kNorm),kv:o?this.h2(2*s,o):this.kvTexture(this.kvPositions),ring:o}}return i}snapshots=new Map;freeSnapshot(e){e.conv.forEach(n=>this.gpu.delete(n)),e.linear.forEach(n=>this.gpu.delete(n)),e.windows.forEach(n=>this.gpu.delete(n)),e.hidden&&this.gpu.delete(e.hidden)}copyRow(e,n,i){this.gpu.run({program:this.gpu.program(Jn),inputs:{uX:e},uniforms:{uOff:{int:n}},output:i,rect:{x:0,y:0,width:e.width,height:1}})}copyHidden(e){if(this.lastRowOnly&&e!==0)throw new Error("The last batch kept only row 0 (see TUNING.lastRowOnly).");let n=this.buffers.residual[0],i=this.gpu.texture(q.RGBA32F,n.width,1);return this.gpu.run({program:this.gpu.program(Jn),inputs:{uX:n},uniforms:{uOff:{int:e}},output:i}),i}copyPositions(e,n,i,s,r,o){for(let a=r;a<o;){let u=a%s,c=Math.min(o-a,s-u);this.gpu.run({program:this.gpu.program(ds),inputs:{uX:e},uniforms:{uPos0:{int:a},uRow0:{int:u},uMod:{int:n}},output:i,rect:{x:0,y:u,width:i.width,height:c}}),a+=c}}get snapshotLimit(){return this.layers.some(e=>e.linear)?Math.max(1,A.linearSnapshots):i2}dropSnapshots(e,n){let i=[...this.snapshots].map(([s,r])=>({position:s,anchor:r.anchor,prefix:r.prefix}));for(let s of up(i,e,n)){let r=this.snapshots.get(s);r&&this.freeSnapshot(r),this.snapshots.delete(s)}}snapshot(e,n=!1){if(n==="prefix"&&this.snapshotLimit<2)return;if(this.guessAt!==null)throw new Error("Snapshot while a guessed token is pending.");let i=this.position,s=this.snapshots.get(i);if(s){e!==void 0&&!s.hidden&&(s.hidden=this.copyHidden(e)),n&&this.keepSnapshot(i,s,n);return}if(!n&&[...this.snapshots.values()].filter(a=>a.anchor||a.prefix).length>=this.snapshotLimit)return;this.dropSnapshots(this.snapshotLimit-1,n===!0?"anchor":n||void 0);let r=this.config.slidingWindow,o={conv:[],windows:[],linear:[],...e!==void 0&&{hidden:this.copyHidden(e)}};for(let a of this.layers){if(a.conv){let c=a.conv.state[0],h=this.gpu.texture(q.RGBA32F,c.width,c.height);this.gpu.run({program:this.gpu.program(Zn),inputs:{uX:c},output:h}),o.conv.push(h)}if(a.linear)for(let c of[a.linear.convState[0],a.linear.state[0]]){let h=this.gpu.texture(q.RGBA32F,c.width,c.height);this.gpu.run({program:this.gpu.program(Zn),inputs:{uX:c},output:h}),o.linear.push(h)}let u=a.attention;if(u?.ring){let c=this.gpu.texture(q.RGBA32UI,u.kv.width,r);this.copyPositions(u.kv,u.ring,c,r,Math.max(0,i-r),i),o.windows.push(c)}}this.keepSnapshot(i,o,n)}keepSnapshot(e,n,i){if(this.snapshots.set(e,n),i){let s=i===!0?"anchor":"prefix";for(let r of this.snapshots.values())r[s]=!1;n[s]=!0}this.dropSnapshots(this.snapshotLimit)}snapshotPosition(e){for(let[n,i]of this.snapshots)if(i[e])return n}copyOf(e){let n=this.gpu.texture(q.RGBA32F,e.width,e.height);try{return this.gpu.run({program:this.gpu.program(Zn),inputs:{uX:e},output:n}),n}catch(i){throw this.gpu.delete(n),i}}get canSaveInside(){return this.layers.every(e=>!e.conv&&!e.attention?.ring)}saving=null;prefixSaving=null;canResume(e){return!!this.snapshots.get(e)?.hidden}resume(e){let n=this.rewind(e),i=this.snapshots.get(n)?.hidden;if(n!==e||!i)throw new Error(`No snapshot to resume at ${e}.`);return this.gpu.run({program:this.gpu.program(Jn),inputs:{uX:i},uniforms:{uOff:{int:0}},output:this.buffers.residual[0],rect:{x:0,y:0,width:i.width,height:1}}),this.headScaled=!1,this.lastRowOnly=!0,n}rewindPosition(e){return Math.max(0,...[...this.snapshots.keys()].filter(n=>n<=e))}rewind(e){this.draft=null,this.guessAt=null;let n=Math.max(0,...[...this.snapshots.keys()].filter(s=>s<=e));for(let[s,r]of this.snapshots)s<=n||(this.freeSnapshot(r),this.snapshots.delete(s));let i=this.snapshots.get(n);return i?(this.restoreState(i,n),this.position=n,n):(this.reset(),0)}restoreState(e,n){let i=this.config.slidingWindow,s=0,r=0,o=0;for(let a of this.layers){if(a.conv&&this.gpu.run({program:this.gpu.program(Zn),inputs:{uX:e.conv[s++]},output:a.conv.state[0]}),a.linear)for(let c of[a.linear.convState[0],a.linear.state[0]])this.gpu.run({program:this.gpu.program(Zn),inputs:{uX:e.linear[o++]},output:c});let u=a.attention;if(u?.ring){let c=e.windows[r++];this.copyPositions(c,i,u.kv,u.ring,Math.max(0,n-i),n)}}}copyWhole(e,n=this.gpu.texture(e.internal,e.width,e.height)){try{return this.gpu.run({program:this.gpu.program(ds),inputs:{uX:e},uniforms:{uPos0:{int:0},uRow0:{int:0},uMod:{int:e.height}},output:n,rect:{x:0,y:0,width:Math.min(e.width,n.width),height:Math.min(e.height,n.height)}}),n}catch(i){throw this.gpu.delete(n),i}}cloneSnapshot(e){let n={conv:[],windows:[],linear:[]};try{for(let i of e.conv)n.conv.push(this.copyOf(i));for(let i of e.linear)n.linear.push(this.copyOf(i));for(let i of e.windows)n.windows.push(this.copyWhole(i));return n}catch(i){throw this.freeSnapshot(n),i}}savedPrefixBytes(e){let n=this.snapshots.get(e);if(!n)return 0;let i=0;for(let o of[...n.conv,...n.linear,...n.windows])i+=o.bytes;let s=2**this.kvShift,r=this.kvWidth()*Math.ceil(e/s)*Math.min(e,s)*16;for(let o of this.layers)o.attention&&!o.attention.ring&&(i+=r);return i}savePrefix(e){let n=this.snapshots.get(e);if(!n||e<=0||e>this.position)return;let i=this.cloneSnapshot(n),s=[];try{for(let r of this.layers){let o=r.attention;!o||o.ring||s.push(this.copyWhole(o.kv,this.kvTexture(e)))}}catch(r){throw this.freeSnapshot(i),s.forEach(o=>this.gpu.delete(o)),r}return{position:e,state:i,kv:s}}prefixLayout(e){let n=2**this.kvShift;return{conv:this.layers.filter(i=>i.conv).length,linear:2*this.layers.filter(i=>i.linear).length,windows:this.layers.filter(i=>i.attention?.ring).length,kv:this.layers.filter(i=>i.attention&&!i.attention.ring).length,kvShape:{internal:q.RGBA32UI,width:this.kvWidth()*Math.ceil(e/n),height:Math.min(e,n)}}}prefixTextures(e){return[...e.state.conv,...e.state.linear,...e.state.windows,...e.kv]}async exportPrefix(e){let n=[];for(let i of this.prefixTextures(e))n.push({internal:i.internal,width:i.width,height:i.height,bytes:await this.gpu.readBytes(i)});return n}importPrefix(e,n){if(!Number.isInteger(e)||e<=0||e>=this.contextLength)return;let i=this.prefixLayout(e),s=i.conv+i.linear;if(n.length!==s+i.windows+i.kv||!n.every((l,f)=>l.bytes.byteLength===l.width*l.height*16&&l.width>0&&l.height>0&&(f<s?l.internal===q.RGBA32F:f<s+i.windows?l.internal===q.RGBA32UI&&l.height===this.config.slidingWindow:l.internal===i.kvShape.internal&&l.width===i.kvShape.width&&l.height===i.kvShape.height)))return;let o=[];try{for(let l of n){let f=l.internal===q.RGBA32UI,p=l.bytes.byteLength/4,d=l.bytes.byteOffset%4===0?f?new Uint32Array(l.bytes.buffer,l.bytes.byteOffset,p):new Float32Array(l.bytes.buffer,l.bytes.byteOffset,p):f?new Uint32Array(l.bytes.slice().buffer):new Float32Array(l.bytes.slice().buffer);o.push(this.gpu.texture(l.internal,l.width,l.height,{format:f?q.RGBA_INTEGER:q.RGBA,type:f?q.UNSIGNED_INT:q.FLOAT,pixels:d}))}}catch(l){throw o.forEach(f=>this.gpu.delete(f)),l}let a=l=>o.splice(0,l),u=a(i.conv),c=a(i.linear),h=a(i.windows);return{position:e,state:{conv:u,windows:h,linear:c},kv:o}}freePrefix(e){this.freeSnapshot(e.state),e.kv.forEach(n=>this.gpu.delete(n))}async restorePrefix(e){this.draft=null,this.guessAt=null;for(let s of this.snapshots.values())this.freeSnapshot(s);this.snapshots.clear();let n=e.position;await this.reserve(n);let i=0;for(let s of this.layers){let r=s.attention;!r||r.ring||this.copyWhole(e.kv[i++],r.kv)}if(this.restoreState(e.state,n),this.position=n,this.snapshotLimit>=2)try{this.keepSnapshot(n,this.cloneSnapshot(e.state),"prefix")}catch(s){if(this.gpu.isLost)throw s}return n}debug=null;kvDebug=null;debugTexture(){let e=this.config,n=this.qkvgDims();return this.debug??=this.f32(Math.max(2*e.intermediateSize,n,e.numHeads*e.headDim),this.capacity),this.debug}setImages(e,n="grid"){this.imagePositions=n;let i=0;for(let s of e){let r=s.height*s.width;if(!(s.start>=i&&r>0))throw new RangeError("Images must be in order and not overlap.");if(s.features&&s.features.length!==r*this.config.hiddenSize)throw new RangeError(`An image of ${r} tokens needs ${r*this.config.hiddenSize} feature values.`);i=s.start+r}this.images=e}ropeAt(e){if(this.imagePositions==="sequence")return[e,e,e];let n=0;for(let i of this.images){let s=i.height*i.width;if(e>=i.start+s){n+=Math.max(i.height,i.width)-s;continue}if(e>=i.start){let r=i.start+n,o=e-i.start;return[r,r+Math.floor(o/i.width),r+o%i.width]}break}return[e+n,e+n,e+n]}reset(){this.images=[],this.draft=null,this.guessAt=null,this.position=0,this.shrink();for(let n of this.snapshots.values())this.freeSnapshot(n);this.snapshots.clear();let e=new Float32Array(this.config.hiddenSize*this.convRows());for(let n of this.layers){for(let s of n.conv?.state??[])this.gpu.write(s,{x:0,y:0,width:s.width,height:s.height},{format:q.RGBA,type:q.FLOAT,pixels:e});let i=n.linear;if(i)for(let s of[...i.convState,...i.state])this.gpu.write(s,{x:0,y:0,width:s.width,height:s.height},{format:q.RGBA,type:q.FLOAT,pixels:new Float32Array(s.width*s.height*4)})}}get canDraft(){return!this.layers.some(e=>e.linear)||this.linearDraftsOn}get linearDraftsOn(){let e=this.config.linear;return!!e&&A.linearDrafts>0&&this.chunkedRecurrence&&A.linChunk>=he&&A.linChunk%4===0&&e.numKeyHeads===e.numValueHeads&&!e.keyDecay&&!this.config.streams}draftPipelines="none";get draftsReady(){return!this.config?.linear||!("deferPipelines"in this.gpu)||A.deferWarmUp<=0||this.draftPipelines==="ready"}get draftsCompiling(){return this.draftPipelines==="compiling"}async prepareDraftBatches(){if(this.draftsReady||this.draftPipelines!=="none"||this.guessAt!==null)return;let e=this.gpu;this.draftPipelines="compiling";let{position:n,draft:i,lastRowOnly:s,headScaled:r,guessedToken:o}=this,a=this.layers.map(({linear:l})=>l&&{state:[...l.state],conv:[...l.convState]}),u=this.kvPositions-he*(1+this.querySlots()),c=Math.max(0,Math.min(n,u));if(this.imageRuns(c,he).length){this.draftPipelines="ready";return}e.startDryRun();try{for(let l of[2,he]){this.position=c,await this.forwardDraft(new Array(l).fill(0));for(let f of[[],[[0,0,0,l]]])await this.pick(0,l,1,1,f),await this.argmax(0,l,1,f);this.accept(1)}}finally{e.endDryRun(),Object.assign(this,{position:n,draft:i,lastRowOnly:s,headScaled:r,guessedToken:o}),this.layers.forEach(({linear:l},f)=>{let p=a[f];!l||!p||(l.state[0]=p.state[0],l.state[1]=p.state[1],l.convState[0]=p.conv[0],l.convState[1]=p.conv[1])})}let h=()=>{this.draftPipelines="ready"};e.settlePipelines().then(h,h)}get headRowsAtLoad(){return this.config?.linear?1:he}growHeadForDrafts(){let e=this.buffers,n=this.logitRows*he;if(e.logits.height>=n)return;let i=e.logits;e.logits=this.gpu.texture(q.RGBA32F,Se,n),this.gpu.delete(i)}linearDraftO=null;linearDraftOutput(){let e=this.linDims();if(!e)throw new Error("The model's config has no Gated DeltaNet shapes.");return this.linearDraftO??=this.f32(e.V,he)}linearDraftRows(e){let n=this.linDims();if(!n)throw new Error("The model's config has no Gated DeltaNet shapes.");return e.draftRows??={qk:this.f32(2*n.K,he),delta:this.f32(n.V,he),cum:this.f32(n.H,he),conv:this.f32(n.C,n.l.convKernel-1+he)}}warmCounts={};async warmUp(e={}){this.quadMatmuls&&this.usesF16()&&this.f16Scratch(),this.f16Trim();let n=this.layers;this.work=null;let i=new Set;A.warmSubset>0&&(this.layers=n.filter((o,a)=>{let u=o.conv?"conv":`${o.type}:${o.attention?.ring?"ring":""}`,c=a===0||a===n.length-1||!i.has(u);return i.add(u),c}));let s=!!this.gpu&&"deferPipelines"in this.gpu&&A.deferWarmUp>0,r=async()=>{e.shortOnly?await this.forwardHidden(new Array(Math.min(he+1,this.contextLength)).fill(0)):await this.warmUpLayers()};try{if(s){this.gpu.deferPipelines=!0;try{await r()}finally{this.gpu.deferPipelines=!1,await this.gpu.settlePipelines()}if(!e.shortOnly&&this.canDraft&&!this.config?.linear){this.reset(),this.gpu.deferPipelines=!0;try{await this.warmDraftBatches()}finally{this.gpu.deferPipelines=!1}}}else await r()}finally{this.layers=n,this.work=null,this.reset()}}async warmDraftBatches(){let e=Math.min(he,this.contextLength-1);await this.forwardHidden(new Array(e).fill(0),{draft:!0});for(let n of[[],[[0,0,0,e]]])await this.pick(0,e,1,1,n,!0),this.dropGuess(),await this.argmax(0,e,1,n,!0),this.dropGuess();if(this.accept(1),A.attendChunkTexels>0){let n=[A.attendChunkTexels,A.attendChunkTexelsDecode,A.flashPast];A.attendChunkTexels=A.attendChunkTexelsDecode=1,A.flashPast=0;try{this.reset(),await this.forwardHidden(new Array(e).fill(0),{draft:!0}),this.accept(1)}finally{[A.attendChunkTexels,A.attendChunkTexelsDecode,A.flashPast]=n}}}async warmUpLayers(){let e=this.gpu.compiled.count,n=o=>{this.warmCounts[o]=this.gpu.compiled.count-e,e=this.gpu.compiled.count},i=o=>(o=Math.min(o,this.contextLength),this.position+o>this.contextLength&&this.reset(),new Array(o).fill(0)),s=await this.forwardHidden(i(he+1));n("batch9"),await this.candidates(s,1,1,!0),n("pick"),this.dropGuess(),await this.logits(s),n("logits"),await this.argmax(s,1,1,[]),n("argmax");let r=Math.max(A.f16MinRows,he+1,Math.min(this.batchSize,this.capacity));if(A.f16MinRows<=this.capacity&&r<=this.contextLength&&(await this.forwardHidden(i(r)),n("batchF16")),this.canDraft&&!this.config?.linear&&(await this.forwardHidden(i(2),{draft:!0}),this.accept(1),n("draft")),await this.logits(await this.forwardHidden(i(1))),n("token"),this.snapshot(),this.reset(),A.attendChunkTexels>0){let o=A.attendChunkTexels,a=A.attendChunkTexelsDecode,u=A.flashPast;A.attendChunkTexels=1,A.attendChunkTexelsDecode=1,A.flashPast=0;try{await this.forwardHidden(i(Math.min(12,this.contextLength-1))),await this.logits(await this.forwardHidden(i(1))),n("chunked")}finally{A.attendChunkTexels=o,A.attendChunkTexelsDecode=a,A.flashPast=u,this.reset()}}}async recurrenceError(e){let n=this.layers.findIndex(c=>c.linear),i=A.linChunk;if(n<0||!this.chunkedRecurrence||i<=0)return 0;let s=async c=>{A.linChunk=c;try{this.reset(),await this.forward(e);let h=this.layers[n].linear;if(!h)throw new Error("The model's config has no Gated DeltaNet shapes.");return await this.gpu.readNow(h.state[0])}finally{A.linChunk=i}},r=await s(0),o=await s(i);this.reset();let a=0,u=0;for(let c=0;c<r.length;c++){if(!Number.isFinite(o[c]))return 1/0;a=Math.max(a,Math.abs(o[c]-r[c])),u=Math.max(u,Math.abs(r[c]))}return u>0?a/u:a}async selfCheck(){let e=Array.from({length:Math.min(40,this.contextLength-1)},(r,o)=>ad(o,this.config.vocabSize)),n=0,i=this.layers,s=this.config;if(!s.linear){let r=new Set;this.layers=i.filter((o,a)=>{let u=`${o.type}:${o.attention?.ring?"ring":"plain"}`,c=a===0||a===i.length-1||!r.has(u);return r.add(u),c}),this.config={...s,layerTypes:this.layers.map(o=>o.type)},this.work=null}try{if(!this.config.linear&&A.attendChunkTexels>0){this.chunkErrors=[];try{let r=await Br(this,e,!0),o=Math.max(0,...this.chunkErrors);n=o<1?(r+o)/(1-o):1/0}finally{this.chunkErrors=null}try{n=Math.max(n,await this.panelError(e,!0))}finally{this.reset()}}else if(n=await Br(this,e),n=Math.max(n,await this.recurrenceError(e)),A.attendChunkTexels>0){let r=A.attendChunkTexels,o=A.attendChunkTexelsDecode;A.attendChunkTexels=1,A.attendChunkTexelsDecode=1;try{n=Math.max(n,await Br(this,e.slice(0,24)))}finally{A.attendChunkTexels=r,A.attendChunkTexelsDecode=o}n=Math.max(n,await this.panelError(e))}n=Math.max(n,await this.headError());for(let r of[this.debug,this.kvDebug])r&&this.gpu.delete(r);return this.debug=this.kvDebug=null,n}finally{this.layers=i,this.config=s,this.work=null,this.reset()}}async headError(){let e=[...this.embeddingSamples.keys()].slice(0,Math.max(0,this.contextLength-1)),n=this.finalNormValues;if(!e.length||!n)return 0;let i=this.config.hiddenSize,s=this.layers.length-1,r,o;this.reset();let a;try{a=await this.forward(e,async(m,g,w)=>{m===-1&&g==="embedding"?r=(await w()).data:m===s&&g==="l_out"&&(o=await w())})}finally{this.reset()}if(!r||!o)return 0;let u=0;e.forEach((m,g)=>{let w=this.embeddingSamples.get(m),v=0,x=0;for(let k=0;k<i;k++)v=Math.max(v,Math.abs(r[g*i+k]-w[k])),x=Math.max(x,Math.abs(w[k]));u=Math.max(u,x>0?v/x:v)});let c=o.data.subarray((o.rows-1)*i,o.rows*i),h=0;for(let m=0;m<i;m++)h+=c[m]*c[m];let l=1/Math.sqrt(h/i+this.config.normEps),f=e.map(m=>{let g=this.embeddingSamples.get(m),w=0;for(let v=0;v<i;v++)w+=g[v]*c[v]*l*n[v];return w}),p=Math.max(...f.map(Math.abs)),d=Math.max(...e.map((m,g)=>Math.abs(a[m]-f[g])));return Math.max(u,p>0?d/p:d)}async panelError(e,n=!1){if(!this.mrt.chunks)return 0;let i=[A.flashPast,A.flashChunkTexels,A.flashDecode],s=this.tuned.flashDecode;this.tuned.flashDecode=null;try{return A.flashPast=0,A.flashChunkTexels=1,A.flashDecode=1,n||(this.reset(),await this.forwardHidden(e.slice(0,-1))),this.panelErrors=[],await this.forwardHidden(e.slice(-1)),await this.gpu.finish(),this.panelErrors.length?Math.max(...this.panelErrors):1/0}finally{[A.flashPast,A.flashChunkTexels,A.flashDecode]=i,this.tuned.flashDecode=s,this.panelErrors=null,this.reset()}}panelErrors=null;chunkErrors=null;async project(e,n,i,s,r){if(s<=he)return this.splitPartials(e,n,s,r);if(r)throw new Error("Only split matmuls fold the norm in.");return await this.matmul(e,n,i,s),0}partials(){return this.buffers.partial}fromSplit(e,n,i){return Mi(Ic(e,n),i)}slicing=new Map;quadOf(e){return this.slicing.get(e.id)?.quad?this.quads.get(e.id):void 0}quadInputs(e,n){let i=this.quadOf(n);return i?{[`${e}_B`]:i}:{}}readPair(e,n,i){if(!this.quadOf(i))return e;let s=this.slicing.get(i.id)?.split??1;return Wc(Uc(e,[n]),s)}pairIn(e){let n=this.slicing.get(e.id)??{split:1,stride:0};return{uPairSplit:{int:n.split},uSliceStride:{int:n.stride}}}f16=null;f16Kept=new Map;takesF16(e){let n=this.tuned.f16Matmul??A.f16Matmul;return e.bits===4&&n>0&&(!e.rgba4||n>1)}eightTakesF16(e,n){return A.bufferGemm8>0&&e.bits===8&&!!e.stored&&!!n.wbuf&&e.K<=n.kMax}eightScratch(e,n){if(e.bits!==8||!this.quads.has(n.id)||A.quad<=0||!this.usesF16())return!1;if(!e.stored){if(!e.bytes||A.glScratch8<=0)return!1;let s=this.f16Scratch();return s&&e.K<=s.kMax?s:!1}if(!(this.f16Pack()&2))return!1;let i=this.f16Scratch();return i&&this.eightTakesF16(e,i)?i:!1}layerMats(){return this.layers.flatMap(e=>[e.conv?.inProj,e.conv?.outProj,e.attention?.qkvg,e.attention?.o,e.linear?.inProj,e.linear?.ba,e.linear?.outProj,e.gateUp,e.down]).filter(e=>!!e)}f16Mats(){return this.layerMats().filter(e=>e.bits===4)}usesF16(){return this.layerMats().some(e=>this.takesF16(e))}f16Pack(){let e=(this.tuned.f16Pack??A.f16Pack)&3;return this.h2Weights?e|2:e}h2Weights=!1;f16Trim(){let e=this.f16;if(!e)return;let n=!this.usesF16(),i=this.f16Pack();if(e.w&&(n||i&2)&&(this.gpu.delete(e.w),e.w=void 0),e.wh2&&(n||!(i&2))&&(this.gpu.delete(e.wh2),e.wh2=void 0),e.wbuf&&(n||!(i&2))&&(this.gpu.delete(e.wbuf),e.wbuf=void 0),e.a&&(n||i&1)){for(let s of e.a)this.gpu.delete(s);e.a=void 0}}f16Scratch(){let e=this.f16Sized();if(!e)return!1;let n=this.f16Pack();return(n&3)!==3&&!(e.halfRenders??=this.gpu.canRender([q.RGBA16F]))?!1:(n&2&&this.bufferGemm()?e.wbuf??=this.gpu.storage(e.width/2*e.hd*16,e.width/2,e.hd):n&2?e.wh2??=this.gpu.texture(q.RGBA32UI,e.width/2,e.hd):e.w??=this.gpu.texture(q.RGBA16F,e.width,e.hd),n&1||(e.a??=Array.from({length:Math.max(1,A.f16ActivationBuffers)},()=>this.gpu.texture(q.RGBA16F,e.kMax/4,this.capacity))),e)}f16Sized(){let e=this.rgba4Layers?Math.max(0,A.f16ScratchMiB):A.f16ScratchBytesMiB,n=e<0?this.byteF16Budget().next/2**20:e;if(this.f16&&this.f16.mib!==n&&(this.f16Kept.set(this.f16.mib,this.f16),this.f16=this.f16Kept.get(n)??null,this.f16Kept.delete(n)),this.f16!==null)return this.f16;let i=this.f16Mats();if(i.length===0)return this.f16=!1;let s=this.gpu.limits.maxTextureSize,r=Math.max(...i.map(a=>a.K)),o=null;if(n>0){let a=n*1048576/8,u=1/0;for(let c=s&-4;c>=64;c=c>>1&-4){let h=this.rgba4Layers?1/0:Math.max(...i.map(p=>Math.ceil(p.N/c)*(p.K/4))),l=Math.min(s,Math.floor(a/c),h)&-2;if(l<r/4)continue;let f=i.reduce((p,d)=>{let{kbSlice:m,slices:g}=this.quadSlices(d,A.quadMaxSplit),w=t.f16Plan({hd:c,width:l},d.N,m,g);return p+Math.ceil(g/w.group)*Math.ceil(d.N/w.rows)},0);(f<u||!this.rgba4Layers&&f===u&&f===i.length&&o&&l*c<o.width*o.hd)&&(u=f,o={hd:c,width:l})}}else for(let a=s&-4;a>=64;a=a>>1&-4){let u=Math.max(...i.map(c=>Math.ceil(c.N/a)*(c.K/4)));u<=s&&(!o||u*a<o.width*o.hd)&&(o={hd:a,width:u})}return o?(this.f16={hd:o.hd,width:o.width,kMax:r,mib:n,next:0},this.f16):this.f16=!1}quadSlices(e,n){let i=A.quadSliceK*(e.groups>2048?2:1),s=Math.ceil(e.blocks/Math.max(1,Math.min(n,Math.round(e.K/i))));return{kbSlice:s,slices:Math.ceil(e.blocks/s)}}async matmul(e,n,i,s){let r=n.bits;if(r===6)throw new ae("Q6_K weights are only read as the output head.");let o={uA:e,uW:n.quants,uS:n.scales,...n.zeros&&{uZ:n.zeros}},a={uKb:{int:n.blocks},uH:{int:n.rowsPerColumn},uRowTexels:{int:n.rowTexels},uG:{int:n.groups}},u=this.quads.get(i.id),c=this.eightScratch(n,i),h=!!c;if((n.rgba4||n.bits===4||h)&&u&&A.quad>0){let f=Math.ceil(s/4),p=s<A.f16MinRows,d=Math.min(p?this.tuned.shortSplit??A.quadMaxSplit:A.quadMaxSplit,Math.floor(i.height/Math.ceil(this.capacity/4))),{kbSlice:m,slices:g}=this.quadSlices(n,d),w=h?c:this.takesF16(n)&&(!n.rgba4||s>=A.f16MinRows)?this.f16Scratch():!1;if(w){let v=n.K/4,x=this.f16Pack(),k=(x&2)!==0,y=k?w.wbuf??w.wh2:w.w;if(!y)throw new ae("The f16 matmul's scratch is missing.");let b=e;if(!(x&1)&&e.internal!==q.RGBA16F){if(!w.a)throw new ae("The f16 matmul's scratch is missing.");b=w.a[w.next],w.next=(w.next+1)%w.a.length,await this.gpu.runAsync({name:"dequant",program:this.gpu.program(Zu),inputs:{uA:e},output:b,rect:{x:0,y:0,width:v,height:Math.min(f*4,b.height)}})}let S=this.storedQuants(n),$=!!w.wbuf&&k;if($&&!S)throw new ae("The f16 matmul's buffer scratch needs the weights in a buffer.");let T=S?this.gpu.nativeProgram(this.bufferDequantSpec(k,$,h?8:4,n.packed)):null,O=S?null:this.gpu.program(n.rgba4?this.scalesOf(n,zc({zeros:!!n.zeros||n.packed,h2:k})):Gc({zeros:!!n.zeros,words:!n.bytes,unorm:n.unorm,packed:n.packed,h2:k,eight:h})),L=this.gpu.program(jc({half:A.f16Half>0||this.precision==="mediump",packed:x})),_=$&&"nativeProgram"in this.gpu?this.gpu.nativeProgram(this.promptBufferSpec(n.blocks%m===0?m*4:0)):A.nativePromptMatmul>0&&x===0&&!(A.f16Half>0||this.precision==="mediump")&&"nativeProgram"in this.gpu?this.gpu.nativeProgram(this.promptSpec??=Uu()):null,E=m*8,C=t.f16Plan(w,n.N,m,g);for(let F=0;F<g;F+=C.group){let R=Math.min(g,F+C.group),N=F*E,P=Math.min(v,R*E)-N;for(let D=0;D<n.N;D+=C.rows){let M=Math.min(C.rows,n.N-D);await this.gpu.runAsync({name:"dequant",program:T??O,inputs:S?{uW:S,uS:n.scales}:{uW:n.quants,uS:n.scales,...n.zeros&&{uZ:n.zeros}},uniforms:{uKb:{int:n.blocks},uH:{int:n.rowsPerColumn},uRowTexels:{int:n.rowTexels},uWidth:{int:n.quants.width},uKq:{int:P},uKq0:{int:N},uHd:{int:w.hd},uN:{int:M},uRow0:{int:D},uStride:{int:y.width}},output:y,rect:{x:0,y:0,width:Math.ceil(M/w.hd)*P/(k?2:1),height:Math.min(w.hd,M)},work:k?6:3}),await this.gpu.runAsync({name:"matmul",program:_??L,inputs:{uW:y,uA:b},uniforms:{uKq:{int:v},uKqW:{int:P},uKq0:{int:N},uHd:{int:w.hd},uSliceRows:{int:f},uKqSlice:{int:E},uRow0:{int:D},uStride:{int:y.width}},output:[i,u],rect:{x:D/4,y:F*f,width:Math.ceil(M/4),height:f*(R-F)},work:E*8,..._?A.gemmColumnBands>0&&{bandColumns:16}:this.glColumnBands()})}}this.slicing.set(i.id,{split:g,stride:f,quad:!0});return}if(n.rgba4){await this.gpu.runAsync({name:"matmul",program:this.gpu.program(this.scalesOf(n,Lc({zeros:!!n.zeros||n.packed}))),inputs:o,uniforms:{...a,uSliceRows:{int:f},uKbSlice:{int:m}},output:[i,u],rect:{x:0,y:0,width:n.groups,height:f*g},work:m*40,...this.glColumnBands()}),this.slicing.set(i.id,{split:g,stride:f,quad:!0});return}}let l=r===8?this.storedQuants(n):null;if(l){this.slicing.set(i.id,{split:1,stride:0}),await this.gpu.runAsync({name:"matmul",program:this.gpu.nativeProgram(this.pairSpec8??=Qu()),inputs:{uA:e,uS:n.scales,uW:l},uniforms:{...a,uWidth:{int:n.quants.width}},output:i,rect:{x:0,y:0,width:n.groups,height:Math.ceil(s/2)},work:n.blocks*24,...this.glColumnBands()});return}if(n.stored)throw new ae(`A ${n.N}\xD7${n.K} matrix in a storage buffer reached a texture matmul (${s} rows).`);if(n.rgba4){let f=Math.ceil(s/2),p=n.groups<=A.sliceGroups&&i.height>=2*f?2:1,d=n.groups;await this.gpu.runAsync({name:"matmul",program:this.gpu.program(this.scalesOf(n,_c({zeros:!!n.zeros||n.packed}))),inputs:o,uniforms:{...a,uSliceRows:{int:f},uKbSlice:{int:Math.ceil(n.blocks/p)}},output:i,rect:{x:0,y:0,width:d,height:f*p},work:Math.ceil(n.blocks/p)*24,...this.glColumnBands()}),this.slicing.set(i.id,{split:p,stride:f});return}this.slicing.set(i.id,{split:1,stride:0}),await this.gpu.runAsync({name:"matmul",program:this.gpu.program(ms({bits:r,zeros:!!n.zeros,wrap:!1,precision:this.precision,bytes:n.bytes,unorm:n.unorm,packed:n.packed,pair:!0})),inputs:o,uniforms:a,output:i,rect:{x:0,y:0,width:n.groups,height:Math.ceil(s/2)},work:n.blocks*24,...this.glColumnBands()})}splitPartials(e,n,i,s,r=0,o=this.buffers.partial){let a=n.rgba4||n.bits===4&&n.bytes||!!n.stored;if(s&&!a&&s!=="prescaled")throw new Error("Only 4-bit RGBA4 or byte matmuls fold the norm weights in.");let u=n.bits;if(u===6)throw new ae("Q6_K weights are only read as the output head.");let c={uA:e,uW:n.quants,uS:n.scales,...n.zeros&&{uZ:n.zeros}},h={uKb:{int:n.blocks},uH:{int:n.rowsPerColumn},uRowTexels:{int:n.rowTexels},uG:{int:n.groups}},l=this.storedQuants(n);if(l){let f=this.gpu,p=o.internal===q.RGBA16F?"rgba16float":"rgba32float",d=s?s==="prescaled"?s:"weights":!1,g=(A.bufferPairs<0?!((this.tuned.matvec??0)>0):A.bufferPairs>0)?Math.max(2,Math.min(A.maxSplit,2**Math.floor(Math.log2(Math.max(1,n.blocks/A.bufferBlocks))))):1,w=n.bits===8?8:4,v=n.packed,x=`${d} ${p} ${g} ${w} ${v}`,k=this.bufferSpecs.get(x);return k||this.bufferSpecs.set(x,k=g>1?Gu({normed:d,lanes:g,format:p,bits:w,zeros:v}):Xr({normed:d,wg:A.bufferMatvecThreads,format:p,bits:w,zeros:v})),this.gpu.run({name:"matmul",program:f.nativeProgram(k),inputs:s?s==="prescaled"?{uA:this.scaledOf(e),uS:n.scales,uR:e,uW:l}:{uA:e,uS:n.scales,uNorm:s,uR:e,uW:l}:{uA:e,uS:n.scales,uW:l},uniforms:{uKb:{int:n.blocks},uH:{int:n.rowsPerColumn},uRowTexels:{int:n.rowTexels},uWidth:{int:n.quants.width},uG:{int:n.groups},uAOff:{int:s==="prescaled"?this.config.hiddenSize/4+st:0},uROff:{int:this.config.hiddenSize/4},uTexels:{int:this.config.hiddenSize/4},uParts:{int:s==="prescaled"&&this.sumsInOne(e)?1:this.parts},uEps:this.config.normEps},output:o,rect:{x:r,y:0,width:n.groups,height:i}}),g}{let f=Math.max(1,Math.min(A.maxSplit,Math.ceil(A.splitFragments/n.groups),n.blocks/4)),p=Math.ceil(n.blocks/f),d=Math.ceil(n.blocks/p);return this.gpu.run({name:"matmul",program:this.gpu.program(hn(a?$c({zeros:!!n.zeros,bytes:!n.rgba4,unorm:n.unorm,packed:n.packed,normed:s?s==="prescaled"?s:"weights":!1,offset:r>0,stream:A.streamMatvec>=0?A.streamMatvec>0:this.tuned.streamMatvec===!0}):ms({bits:u,zeros:!!n.zeros,wrap:!1,precision:this.precision,bytes:n.bytes,unorm:n.unorm,packed:n.packed,split:!0,normed:s==="prescaled"?s:!1,offset:r>0}),s==="prescaled"&&this.sumsInOne(e)?1:this.parts)),inputs:s?s==="prescaled"?{...c,uA:this.scaledOf(e),uR:e}:{...c,uNorm:s,uR:e}:c,uniforms:{...h,uSplit:{int:d},uKbSlice:{int:p},...r>0&&{uGx0:{int:r}},...s&&{uAOff:{int:this.config.hiddenSize/4+st},uROff:{int:this.config.hiddenSize/4},uParts:{int:this.parts},uTexels:{int:this.config.hiddenSize/4},uEps:this.config.normEps}},output:o,rect:{x:r,y:0,width:n.groups,height:i*d}}),d}}get parts(){return this.tuned.rmsParts??A.rmsParts}fusedAddPrograms=new Set;sumsInOne(e){return"lastWriter"in this.gpu&&this.fusedAddPrograms.has(this.gpu.lastWriter(e))}get q6HeadSplit(){return this.nativeHeadOn?A.nativeHeadSplit:A.q6HeadSplit}get nativeHeadOn(){return A.nativeHead>0&&"nativeProgram"in this.gpu}orderStage=null;nativePicks(e,n){if(A.nativePick<=0||e.length>0||!("nativeProgram"in this.gpu))return null;let i=this.gpu,s=(r,o)=>{let a=this.pickSpecs.get(r);return a||this.pickSpecs.set(r,a=o()),i.nativeProgram(a)};return{max:s("max",Lu),argmax:s(`argmax ${n}`,()=>Qr({chunks:n,rows:!1})),rows:s(`rows ${n}`,()=>Qr({chunks:n,rows:!0}))}}pickSpecs=new Map;storedQuants(e){return e.stored??null}storeQuants(e){A.bufferMatvec<=0||!("toStorage"in this.gpu)||(e.bits===4||e.bits===8)&&e.bytes&&!e.rgba4&&!e.zeros&&!(e.packed&&e.bits!==4)&&!e.quantPanels&&(e.stored=this.gpu.toStorage(e.quants),e.stored&&this.gpu.delete(e.quants))}glColumnBands(){return A.glColumnBands>0&&!("nativeProgram"in this.gpu)?{bandColumns:32}:{}}workgroupFusions(){return this.gpu.coopThreads>0}bufferSpecs=new Map;promptSpec;pairSpec8;recurrenceSpecs=new Map;recurrenceSpecOf(e){let n=`${e.keyHeadDim} ${e.valueHeadDim} ${A.recurrenceRows}`,i=this.recurrenceSpecs.get(n);return i||this.recurrenceSpecs.set(n,i=Wu({...e,rows:A.recurrenceRows})),i}chunkLoopSpec(e){let n=`chunks ${e.keyHeadDim} ${e.valueHeadDim} ${e.chunk}`,i=this.chunkLoops.get(n);if(i===void 0){try{i=Hu(e)}catch{i=null}this.chunkLoops.set(n,i)}return i}chunkLoops=new Map;bufferDequantSpec(e,n=!1,i=4,s=!1){let r=`dequant ${e} ${n} ${i} ${s}`,o=this.bufferSpecs.get(r);return o||this.bufferSpecs.set(r,o=ju({h2:e,toBuffer:n,bits:i,zeros:s})),o}promptBufferSpec(e){let n=A.gemmRowGroups>0?A.gemmRowGroups:this.gpu.coopThreads>0?1:2,i=`gemm ${e} ${n}`,s=this.bufferSpecs.get(i);return s||this.bufferSpecs.set(i,s=Vu({trips:e,rowGroups:n})),s}bufferGemm(){return A.bufferGemm>0&&"storage"in this.gpu&&this.f16Mats().every(e=>!!e.stored)}flashPartial=null;flashSpecsMap=new Map;flashSpecs(e,n){let i=this.config,s=this.gpu,r=(o,a)=>{let u=this.flashSpecsMap.get(o);return u||this.flashSpecsMap.set(o,u=a()),s.nativeProgram(u)};return{chunks:r(`chunks ${e} ${A.flashKeys}`,()=>zu({headDim:i.headDim,heads:i.numHeads,kvHeads:i.numKvHeads,kvWidth:e,keys:A.flashKeys})),combine:r(`combine ${n}`,()=>Ku({headDim:i.headDim,heads:i.numHeads,split:n,gate:this.gate()}))}}attentionPreps=new Map;attentionPrepSpec(e,n){let i=this.config,s=`${e} ${n}`,r=this.attentionPreps.get(s);return r||this.attentionPreps.set(s,r=Bu({headDim:i.headDim,heads:i.numHeads,kvHeads:i.numKvHeads,kvWidth:n,split:e,ropeLow:tt})),r}promptConvSpec(e,n){let i=`conv ${e} ${n}`,s=this.promptPreps.get(i);if(s===void 0){try{s=Du({width:this.config.convKernel,y:e,slices:n})}catch{s=null}this.promptPreps.set(i,s)}return s}promptPrepSpec(e,n){let i=this.config,s=`batch ${e} ${n}`,r=this.promptPreps.get(s);if(r===void 0){try{r=Iu({headDim:i.headDim,heads:i.numHeads,kvHeads:i.numKvHeads,y:e,slices:n,ropeLow:tt})}catch{r=null}this.promptPreps.set(s,r)}return r}promptPreps=new Map;nativeExpandedSpec(e,n){let i=A.nativeExpandedThreads,s=`expanded ${e} ${n} ${i}`,r=this.nativeHeads.get(s);return r||this.nativeHeads.set(s,r=Ou({split:e,prescaled:n,wg:i})),r}nativeHeads=new Map;nativeHeadSpec(e,n,i,s){let r=`${e} ${n} ${i} ${s}`,o=this.nativeHeads.get(r);return o||this.nativeHeads.set(r,o=qu({split:e,prescaled:n,kbSlice:i,ordered:s})),o}fusedAdds=new Map;rms(e,n,i,s=-1,r=this.config.hiddenSize/4){this.gpu.run({name:"rms",program:this.gpu.program(s>0?Mi(Ei("split"),s):s<0?Ei("f32"):this.readPair(Ei("pair"),"uX",e)),inputs:{uX:e,...s===0&&this.quadInputs("uX",e)},uniforms:{uTexels:{int:r},uChunk:{int:Math.ceil(r/this.parts)},uSplitIn:{int:Math.max(s,0)},...this.pairIn(e)},output:this.buffers.rms,rect:{x:0,y:n,width:this.parts,height:i}})}normToH2(e,n,i,s,r=-1,o=!0,a=this.config.hiddenSize/4,u=this.config.normEps){o||this.rms(e,Math.max(r,0),s,-1,a),this.gpu.run({name:"norm",program:this.gpu.program(hn(tc,this.parts)),inputs:{uX:e,uR:o?e:this.buffers.rms,uNorm:n},uniforms:{uRowIn:{int:r},uROff:{int:o?a:0},uParts:{int:this.parts},uTexels:{int:a},uEps:u},output:i,rect:{x:0,y:0,width:a/2,height:s}})}floatInput(e,n,i=!0){if(!i||A.fusePromptInputs<=0||!this.quadMatmuls||A.quad<=0||e<A.f16MinRows||this.f16Pack()&1||!n.length||!n.every(([r,o])=>this.takesF16(r)&&this.quads.has(o.id)))return null;let s=this.f16Scratch();return s&&s.a?s.a[s.next]:null}normInput(e,n,i,s,r=!0,o=!0){let a=this.floatInput(i,s,o);if(!a)return this.normToH2(e,n,this.buffers.normed,i,-1,r),this.buffers.normed;r||this.rms(e,0,i);let{hiddenSize:u}=this.config;return this.gpu.run({name:"norm",program:this.gpu.program(hn(nc,this.parts)),inputs:{uX:e,uR:r?e:this.buffers.rms,uNorm:n},uniforms:{uRowIn:{int:-1},uROff:{int:r?u/4:0},uParts:{int:this.parts},uTexels:{int:u/4},uEps:this.config.normEps},output:a,rect:{x:0,y:0,width:u/4,height:i}}),a}addNormed(e,n,i,s,r,o=0,a){let{hiddenSize:u}=this.config,c=u/4,h=o>0?"split":this.quadOf(n)?"quad":"pair",l=this.slicing.get(n.id)??{split:1,stride:0},f=o>0?0:Math.max(l.split,1),p=(o>0?A.fusedAdd>0:A.fusedAdd===2||A.fusedAdd===3&&this.workgroupFusions())&&"nativeProgram"in this.gpu,d=`${c} ${!!i} ${!!a} ${h} ${f}`;if(p&&!this.fusedAdds.has(d)){let b=null;try{b=Pu({texels:c,normed:!!i,next:!!a,y:h,slices:f})}catch{b=null}this.fusedAdds.set(d,b)}let m=p?this.fusedAdds.get(d):null;if(m&&"nativeProgram"in this.gpu){let b=this.gpu.nativeProgram(m);this.fusedAddPrograms.add(b);let S=this.quadOf(n);this.gpu.run({name:"add",program:b,inputs:{uH:e,uY:n,...h==="quad"&&S&&{uY_B:S},...i&&{uNorm:i},...a&&{uNext:a}},uniforms:{uSplitIn:{int:o},uParts:{int:this.parts},uEps:this.config.normEps,uBase:{int:c+st},uSliceStride:{int:l.stride}},output:a?[s,this.scaledOf(s)]:s,rect:{x:0,y:0,width:c,height:r}});return}let g=!!i;g&&this.rms(n,0,r,o);let w=b=>this.gpu.program(hn(o?this.fromSplit(b,["uY"],o):this.readPair(b,"uY",n),this.parts)),v={uTexels:{int:c},uEps:this.config.normEps,uROff:{int:0},uParts:{int:this.parts},uSplitIn:{int:o},...this.pairIn(n)},x={uH:e,uY:n,...!o&&this.quadInputs("uY",n),...i&&{uR:this.buffers.rms,uNorm:i}},k=!!a,y=a?[s,this.scaledOf(s)]:s;if(this.gpu.run({name:"add",program:w(Ec(g,k)),inputs:x,uniforms:v,output:y,rect:{x:0,y:0,width:c,height:r}}),this.gpu.run({name:"add",program:w(Mc(g,k)),inputs:x,uniforms:{...v,uChunk:{int:Math.ceil(c/this.parts)},uBase:{int:c}},output:y,rect:{x:c,y:0,width:this.parts,height:r}}),a){let b=c+st;this.gpu.run({name:"add",program:w(Tc(g)),inputs:{...x,uNext:a},uniforms:{...v,uBase:{int:b}},output:y,rect:{x:b,y:0,width:c/2,height:r}})}}async convolve(e,n,i){let s=this.config,r=this.buffers,o=s.hiddenSize/4,a=await this.project(i.a,e.inProj,r.bcx,n,i.norm),u=a?this.partials():r.bcx,c=f=>this.gpu.program(a?this.fromSplit(f,["uBCx"],a):this.readPair(f,"uBCx",u)),h={uBCx:u,...!a&&this.quadInputs("uBCx",u)};if(this.prefixSaving){let f=this.f32(s.hiddenSize,s.convKernel-1);this.prefixSaving.state.conv.push(f),this.gpu.run({name:"conv",program:c(ho(s.convKernel)),inputs:{...h,uState:e.state[0]},uniforms:{uDt:{int:o},uM:{int:this.prefixSaving.row},uSplitIn:{int:a},...this.pairIn(u)},output:f,rect:{x:0,y:0,width:o,height:s.convKernel-1}})}if(n<=he&&A.fuseConv>0&&this.mrt.conv)return this.gpu.run({name:"conv",program:c(Rc(s.convKernel)),inputs:{...h,uState:e.state[0],uConv:e.kernel},uniforms:{uDt:{int:o},uM:{int:n},uSplitIn:{int:a},...this.pairIn(u)},output:[r.convSmall,e.state[1]],rect:{x:0,y:0,width:o,height:Math.max(n,s.convKernel-1)}}),this.convPrefixes(e,n,h,c,a),e.state.reverse(),this.project(r.convSmall,e.outProj,r.opOut,n);let l=!a&&n>=s.convKernel-1&&(A.promptConv>0||A.promptConv<0&&this.workgroupFusions())&&"nativeProgram"in this.gpu?this.promptConvSpec(this.quadOf(u)?"quad":"pair",this.slicing.get(u.id)?.split??1):null;return l&&"nativeProgram"in this.gpu?this.gpu.run({name:"conv",program:this.gpu.nativeProgram(l),inputs:{...h,uState:e.state[0],uConv:e.kernel},uniforms:{uDt:{int:o},uSliceStride:{int:this.slicing.get(u.id)?.stride??0}},output:[r.convOut,e.state[1]],rect:{x:0,y:0,width:s.hiddenSize/8,height:n}}):(this.gpu.run({name:"conv",program:c(Fc(s.convKernel)),inputs:{...h,uState:e.state[0],uConv:e.kernel},uniforms:{uDt:{int:o},uSplitIn:{int:a},...this.pairIn(u)},output:r.convOut,rect:{x:0,y:0,width:s.hiddenSize/8,height:n}}),this.gpu.run({name:"conv",program:c(ho(s.convKernel)),inputs:{...h,uState:e.state[0]},uniforms:{uDt:{int:o},uM:{int:n},uSplitIn:{int:a},...this.pairIn(u)},output:e.state[1],rect:{x:0,y:0,width:o,height:s.convKernel-1}})),this.convPrefixes(e,n,h,c,a),e.state.reverse(),this.project(r.convOut,e.outProj,r.opOut,n)}convPrefixes(e,n,i,s,r){if(!this.keepPrefixes||n<=1)return;let o=this.config,a=o.hiddenSize/4;this.gpu.run({name:"conv",program:s(Cc(o.convKernel)),inputs:{...i,uState:e.state[0]},uniforms:{uDt:{int:a},uSplitIn:{int:r},...this.pairIn(i.uBCx)},output:e.prefixes,rect:{x:0,y:0,width:a,height:(o.convKernel-1)*n}})}querySlots(){let e=this.config;return Math.ceil(e.numHeads*e.headDim/4/this.kvWidth())}queryInCache(e,n,i){let s=this.config;return A.qInCache<=0||n>he||this.kvWidth()%(s.headDim/4)!==0?!1:gp({pos0:i,rows:n,slots:this.querySlots(),ring:e.ring,window:s.slidingWindow,positions:this.kvPositions})}async attend(e,n,i,s,r,o=!1,a=!1,u){let c=this.config,h=this.buffers,l=n==="sliding_attention",f=l?this.ropeSliding:this.ropeFull,p=this.batchRope,d="positions"in p,m="positions"in p?{uniforms:{uPos0:{int:0}},inputs:{uPositions:p.positions}}:{uniforms:{uPos0:{int:p.pos0}},inputs:{}},g=(l?c.ropeDimsSliding:c.ropeDimsFull)/8,w=c.numHeads*c.headDim,v=c.numKvHeads*c.headDim,x=await this.project(r.a,e.qkvg,h.qkvg,i,r.norm);await u?.(x);let k=x?this.partials():h.qkvg,y=P=>this.gpu.program(x?this.fromSplit(P,["uQKVG"],x):this.readPair(P,"uQKVG",k)),b={uQKVG:k,...!x&&this.quadInputs("uQKVG",k)},S=this.kvWidth(),$=e.ring?30:this.kvShift,T=2**$,O=a&&this.queryInCache(e,i,s),L=this.querySlots(),_=s+i,E={kvWidth:S,slots:L,texels:w/4},C=O?Eu(_,L*i,T,e.ring):[],F=e.ring?s%e.ring:s,R=i===1&&x>0&&x<=16&&!d&&O&&C.length===1&&A.nativePrep>0&&c.headDim/4<=64&&"nativeProgram"in this.gpu?this.gpu.nativeProgram(this.attentionPrepSpec(x,S)):null,N=!R&&!x&&!O&&!d&&(!e.ring||i<=e.ring)&&(A.promptPrep>0||A.promptPrep<0&&this.workgroupFusions())&&"nativeProgram"in this.gpu?this.promptPrepSpec(this.quadOf(k)?"quad":"pair",this.slicing.get(k.id)?.split??1):null;if(N&&"nativeProgram"in this.gpu)this.gpu.run({name:"heads",program:this.gpu.nativeProgram(N),inputs:{...b,uQNorm:e.qNorm,uKNorm:e.kNorm,uRope:f},uniforms:{...m.uniforms,uPairTexels:{int:g},uSliceStride:{int:this.slicing.get(k.id)?.stride??0},uRing:{int:e.ring},uKvShift:{int:$},uKvWidth:{int:S},uSlot0:{int:s},uEps:c.normEps,uScale:1/Math.sqrt(c.headDim)},output:[h.q,e.kv],rect:{x:0,y:0,width:w/4,height:i}});else if(R)this.gpu.run({name:"heads",program:R,inputs:{uQKVG:k,uQNorm:e.qNorm,uKNorm:e.kNorm,uRope:f},uniforms:{...m.uniforms,uPairTexels:{int:g},uQX0:{int:C[0].block*S},uQRow0:{int:C[0].row0},uKX0:{int:Math.floor(F/T)*S},uKRow0:{int:F%T},uEps:c.normEps,uScale:1/Math.sqrt(c.headDim)},output:e.kv,rect:{x:0,y:0,width:1,height:1}});else{if(O)for(let{s0:P,row0:D,block:M,run:I}of Eu(_,L*i,T,e.ring)){let B=M*S;this.gpu.run({name:"heads",program:y(gs({out:"cache",rope:!0,norm:!0,headDim:c.headDim,cache:E,...d&&{mrope:d}})),inputs:{...b,uNorm:e.qNorm,uRope:f,...m.inputs},uniforms:{uSplitIn:{int:x},...this.pairIn(k),uBase:{int:0},uPairTexels:{int:g},...m.uniforms,uRowOffset:{int:D-P},uXOff:{int:B},uEps:c.normEps,uScale:1/Math.sqrt(c.headDim)},output:e.kv,rect:{x:B,y:D,width:S,height:I}})}else this.gpu.run({name:"heads",program:y(gs({out:"f32",rope:!0,norm:!0,headDim:c.headDim,...d&&{mrope:d}})),inputs:{...b,uNorm:e.qNorm,uRope:f,...m.inputs},uniforms:{uSplitIn:{int:x},...this.pairIn(k),uBase:{int:0},uPairTexels:{int:g},...m.uniforms,uRowOffset:{int:0},uXOff:{int:0},uEps:c.normEps,uScale:1/Math.sqrt(c.headDim)},output:h.q,rect:{x:0,y:0,width:w/4,height:i}});for(let P=0;P<i;){let D=e.ring?(s+P)%e.ring:s+P,M=D%T,I=Math.floor(D/T)*S,B=Math.min(i-P,T-M,e.ring?e.ring-D:1/0),K=M-P;this.gpu.run({name:"heads",program:y(gs({out:"h2",rope:!0,norm:!0,headDim:c.headDim,...d&&{mrope:d}})),inputs:{...b,uNorm:e.kNorm,uRope:f,...m.inputs},uniforms:{uSplitIn:{int:x},...this.pairIn(k),uBase:{int:w/4},uPairTexels:{int:g},...m.uniforms,uRowOffset:{int:K},uXOff:{int:I},uEps:c.normEps,uScale:1},output:e.kv,rect:{x:I,y:M,width:v/8,height:B}}),this.gpu.run({name:"heads",program:y(Nc(c.headDim)),inputs:b,uniforms:{uSplitIn:{int:x},...this.pairIn(k),uBase:{int:(w+v)/4},uRowOffset:{int:K},uXOff:{int:I+v/8}},output:e.kv,rect:{x:I+v/8,y:M,width:v/8,height:B}}),P+=B}}return await this.attention(e,n,i,s,x,k,o,O),await this.attentionRecheck(e,n,i,s,x,k,O),this.project(h.attnOut,e.o,h.opOut,i)}async attentionRecheck(e,n,i,s,r,o,a){if(!this.panelErrors&&!this.chunkErrors)return;let u=this.config,c=this.buffers,h=u.numHeads*u.headDim,l=async()=>(this.gpu.run({program:this.gpu.program(Tn),inputs:{uX:c.attnOut},output:this.debugTexture(),rect:{x:0,y:0,width:h/4,height:i}}),this.gpu.read(this.debugTexture(),{x:0,y:0,width:h/4,height:i})),f=await l(),p=A.attendChunkTexels,d=A.attendChunkTexelsDecode;A.attendChunkTexels=this.chunkErrors?1:0,this.chunkErrors&&(A.attendChunkTexelsDecode=1);try{await this.attention(e,n,i,s,r,o,!1,a)}finally{A.attendChunkTexels=p,A.attendChunkTexelsDecode=d}let m=await l(),g=0;for(let w=0;w<i;w++){let v=0,x=0,k=!0;for(let y=w*h;y<(w+1)*h;y++)k&&=Number.isFinite(f[y])&&Number.isFinite(m[y]),v+=(f[y]-m[y])**2,x+=m[y]**2;g=Math.max(g,k?Math.sqrt(v/Math.max(x,1e-30)):1/0)}(this.panelErrors??this.chunkErrors)?.push(g),this.chunkErrors&&await this.attention(e,n,i,s,r,o,!1,a)}async attention(e,n,i,s,r,o,a=!1,u=!1){let c=this.config,h=this.buffers,l=n==="sliding_attention",f=this.querySlots(),p=s+i,d=c.numHeads*c.headDim,m=c.numKvHeads*c.headDim,g=R=>this.gpu.program(r?this.fromSplit(R,["uQKVG"],r):this.readPair(R,"uQKVG",o)),w={uQKVG:o,...!r&&this.quadInputs("uQKVG",o)},v=this.kvWidth(),x=e.ring?30:this.kvShift,k={uKvShift:{int:x},uKvWidth:{int:v}},y=c.numHeads/c.numKvHeads,b=this.headGroup(),S=c.numHeads/b,$=!!c.linear,T=h.scores,O=T[0]?.internal===q.RGBA16F,L=R=>Object.fromEntries(R.map((N,P)=>[P===0?"uS":`uS${P}`,N])),_=L(T),E=$?S*Math.min(this.capacity,this.scoreRows()):T[0].height,C=$?Math.min(A.scoreTexels,Math.ceil(this.contextLength/4)):T[0].width,F=c.headDim/8;if(i===1&&u&&r>0&&r<=16&&A.nativeAttend>0&&"nativeProgram"in this.gpu&&Vr({headDim:c.headDim,heads:c.numHeads,kvHeads:c.numKvHeads,keys:A.flashKeys})){let R=l?Math.max(0,s-c.slidingWindow+1):0,N=s+1-R,P=Math.ceil(N/A.flashKeys),D=c.numHeads*(2*F+1),M=Math.ceil(this.contextLength/A.flashKeys);(this.flashPartial?.width!==D||this.flashPartial.height<M)&&(this.flashPartial&&this.gpu.delete(this.flashPartial),this.flashPartial=this.gpu.texture(q.RGBA32F,D,M));let I=this.flashSpecs(v,r);this.gpu.run({name:"attend",program:I.chunks,inputs:{uKV:e.kv},uniforms:{uQSlot0:{int:p},uRing:{int:e.ring},uJ0:{int:R},uKeys:{int:N},uQPos:{int:s},uWindow:{int:l?c.slidingWindow:0},uKvShift:{int:x}},output:this.flashPartial,rect:{x:0,y:0,width:c.numKvHeads,height:P}}),this.gpu.run({name:"attend",program:I.combine,inputs:{uP:this.flashPartial,uQKVG:o},uniforms:{uChunks:{int:P},uGateTexel:{int:(d+2*m)/4}},output:h.attnOut,rect:{x:0,y:0,width:c.numHeads,height:1}});return}for(let R=0;R<i;){let N=l?Math.max(0,s+R-c.slidingWindow+1):0,P=Math.ceil((s+i-N)/4),D=Math.min(P,C,this.mrt.chunks?A.scoreTexels:1/0),M=Math.ceil(P/D),I=Math.max(1,Math.floor(C/D)),B=Math.min(i-R,Math.max(1,Math.floor(I*E/S))),K=Math.max(1,Math.min(Math.max(2,Math.ceil(Cl/M)),Math.floor(this.gpu.limits.maxTextureSize/M))),X=me=>Math.max(A.attendChunkTexels,Math.ceil(me/K)),ie=this.scoreRows()*Cl;if(M>1){let me=M*Math.ceil(D/X(D));B=Math.min(B,Math.max(1,Math.floor(ie/me)))}let se=s+R+B-N,G=Math.ceil(se/4),H=Math.ceil(G/D),J=me=>Math.ceil(Math.min(G,D)/me),te=me=>H*J(me),Y=X(Math.min(G,D));if(i<=he&&A.attendDecodeChunking>0){let me=Math.min(G,D),ce=Math.min(me,Math.max(A.attendChunkTexels,2**Math.round(Math.log2(Math.sqrt(G/2)))));for(;ce<me&&B*te(ce)>ie;)ce*=2;Y=ce}let V=S*B,W={uRows:{int:B},uM0:{int:R},uRing:{int:e.ring},uKt:{int:Math.min(G,D)},uPanelRows:{int:E},...k},Q=me=>B*me*c.numHeads*c.headDim*2*A.paceAttention,oe={uSegRows:{int:V},uSegKeys:{int:4*D}},ve=async(me,ce,Re)=>{let Ge=Math.ceil(Re*V/E)*Math.min(G,D),_e=Math.min(E,Re*V);if($){let Ie=this.growScoreBuffers(Ge,_e,b);Ie!==T&&(T=Ie,_=L(Ie))}await this.gpu.runAsync({name:"scores",program:this.gpu.program(Pc(c.headDim,b,u?{kvWidth:v,slots:f}:void 0,O)),inputs:u?{uK:e.kv}:{uQ:h.q,uK:e.kv},uniforms:{...W,...u&&{uQSlot0:{int:p}},...oe,uJ0:{int:me},uKeys:{int:ce},uPos0:{int:s},uWindow:{int:l?c.slidingWindow:0},uGroup:{int:y},uTotalRows:{int:Re*V}},output:b===1?T[0]:T,rect:{x:0,y:0,width:Ge,height:_e},work:c.headDim/8*(4+2*b)})},ue=te(Y),ye=i<=he?Math.max(A.attendChunkTexelsDecode,2*A.attendChunkTexels):2*A.attendChunkTexels,be=Math.max(1,Math.floor(I*E/V));if(i<=he&&(this.tuned.flashDecode!=null&&(se>=(this.tuned.flashDecodeFrom??0)||this.gpu.cheapPasses)?this.tuned.flashDecode:A.flashDecode)>0&&A.attendChunkTexels>0&&this.mrt.chunks&&G>(A.flashPast>=0?A.flashPast:ye)&&B===i-R&&H<=be){let me=d/8/b,ce=Ip({kt:G,segTexels:D,segments:H,slice:B,panelW:me,maxWidth:this.gpu.limits.maxTextureSize,chunkTexels:A.flashChunkTexels,maxChunks:r2,maxPanels:A.flashPanels}),Re=this.panelBuffers(ce.width,ce.height,b),Ge={uOutPanels:{int:ce.across},uOutPanelW:{int:me}};await ve(N,se,H),await this.gpu.runAsync({name:"attend",program:this.gpu.program(Vc(c.headDim,b,A.flashUnroll,A.flashOnline>0,O)),inputs:{..._,uV:e.kv},uniforms:{...W,...oe,...Ge,uSegChunks:{int:ce.segChunks},uJ0:{int:N},uKeys:{int:se},uGroup:{int:y},uVOff:{int:m/8},uSliceQ:{int:B},uChunkTexels:{int:ce.chunkTexels}},output:Re,rect:{x:0,y:0,width:ce.width,height:ce.height},work:ce.chunkTexels*(2*b+8)}),await this.gpu.runAsync({name:"attend",program:g(Xc(c.headDim,this.gate(),b)),inputs:{...Object.fromEntries(Re.map((_e,Ie)=>[`uP${Ie}`,_e])),...w},uniforms:{uSplitIn:{int:r},...this.pairIn(o),...Ge,uM0:{int:R},uSliceQ:{int:B},uChunks:{int:ce.chunks},uGateTexel:{int:(d+2*m)/4}},output:h.attnOut,rect:{x:0,y:R,width:d/8,height:B},work:ce.chunks*3*b+2}),R+=B;continue}if(H>1||this.mrt.chunks&&A.attendChunkTexels>0&&G>ye&&B*ue<=ie){let me=this.chunkBuffers(B*ue,b),ce=J(Y),Re=Math.max(1,Math.floor(I*E/V)),Ge=Math.min(H,Re,A.segmentGroup||1/0),_e=0;for(let Ie=0;Ie<H;Ie+=Ge){let Wt=Math.min(Ge,H-Ie),vn=N+4*Ie*D,Wn=Math.min(se-4*Ie*D,4*Wt*D);await ve(vn,Wn,Wt),await this.gpu.runAsync({name:"attend",program:this.gpu.program(Hc(c.headDim,b,O)),inputs:{..._,uV:e.kv},uniforms:{...W,...oe,uSegChunks:{int:ce},uJ0:{int:vn},uKeys:{int:Wn},uGroup:{int:y},uVOff:{int:m/8},uSliceQ:{int:B},uChunkTexels:{int:Y},uChunk0:{int:_e}},output:me,rect:{x:0,y:_e*B,width:d/8/b,height:B*Wt*ce},work:Y*(2*b+8)}),_e+=Wt*ce,a&&await this.charge(Q(Wn))}await this.gpu.runAsync({name:"attend",program:g(Qc(c.headDim,this.gate(),b)),inputs:{...Object.fromEntries(me.map((Ie,Wt)=>[`uP${Wt}`,Ie])),...w},uniforms:{uSplitIn:{int:r},...this.pairIn(o),uM0:{int:R},uSliceQ:{int:B},uChunks:{int:_e},uGateTexel:{int:(d+2*m)/4}},output:h.attnOut,rect:{x:0,y:R,width:d/8,height:B},work:_e*3*b+2}),R+=B;continue}a&&await this.charge(Q(se)),await ve(N,se,1),await this.gpu.runAsync({name:"attend",program:g(qc(c.headDim,this.gate(),b)),inputs:{..._,uV:e.kv,...w},uniforms:{uSplitIn:{int:r},...this.pairIn(o),...W,uJ0:{int:N},uKeys:{int:se},uGroup:{int:y},uGateTexel:{int:(d+2*m)/4},uVOff:{int:m/8}},output:h.attnOut,rect:{x:0,y:R,width:d/8,height:B},work:Math.ceil(se/4)*10}),R+=B}}gate(){let e=this.config;return e.attentionGate?e.gatePerDim?"dim":!0:!1}async linearAttend(e,n,i,s,r,o=!1){let a=this.linDims(),u=this.buffers,c=u.lin;if(!a||!c)throw new Error("The model's config has no Gated DeltaNet shapes.");if(o&&r===void 0&&!this.prefixSaving&&this.fusesLinear(e,n))return this.linearFused(e,n,i);let h=a.l.keyHeadDim,l=a.l.valueHeadDim,f=a.l.convKernel,p=a.H/4,d=a.K/4,m=a.V/4,g=a.C/4,w=(N,P,D)=>M=>this.gpu.program(D?this.fromSplit(M,[N],D):this.readPair(M,N,P)),v=(N,P,D)=>({[N]:P,...!D&&this.quadInputs(N,P)}),x=A.linChunk,k=this.keepPrefixes&&n>1?this.linearDraftRows(e):null,y=this.chunkedRecurrence&&x>0&&x%4===0&&(n>=Math.max(2,A.linChunkMin)||!!k)&&a.l.numKeyHeads===a.l.numValueHeads,b=e.ba.bits===4&&!!e.ba.stored&&this.quads.has(u.opOut.id)&&A.quad>0&&this.takesF16(e.ba),S=n>he&&(b||this.eightScratch(e.ba,u.opOut))?u.opOut:c.ba,$=await this.project(i.a,e.ba,S,n,i.norm),T=$?this.partials():S;this.gpu.run({name:"linear",program:w("uBA",T,$)(Oc(p,y)),inputs:{...v("uBA",T,$),uA:e.a,uDt:e.dtBias},uniforms:{uSplitIn:{int:$},...this.pairIn(T)},output:c.gates,rect:{x:0,y:0,width:2*p,height:n}});let O=await this.project(i.a,e.inProj,c.inProj,n,i.norm),L=O?this.partials():c.inProj,_=w("uIn",L,O),E=v("uIn",L,O),C={uSplitIn:{int:O},...this.pairIn(L)};if(this.prefixSaving){let N=this.f32(a.C,f-1);this.prefixSaving.state.linear.push(N),this.gpu.run({name:"linear",program:_(ti(f)),inputs:{...E,uState:e.convState[0]},uniforms:{...C,uM:{int:this.prefixSaving.row}},output:N,rect:{x:0,y:0,width:g,height:f-1}})}this.gpu.run({name:"linear",program:_(fo(f)),inputs:{...E,uState:e.convState[0],uConv:e.kernel},uniforms:C,output:c.qkv,rect:{x:0,y:0,width:g,height:n}}),k&&this.gpu.run({name:"linear",program:_(ti(f)),inputs:{...E,uState:e.convState[0]},uniforms:{...C,uM:{int:0}},output:k.conv,rect:{x:0,y:0,width:g,height:f-1+n}});for(let N of[n,...r!==void 0?[r]:[]]){let P=N===r?this.f32(a.C,f-1):e.convState[1];N===r&&this.saving?.push(P),this.gpu.run({name:"linear",program:_(ti(f)),inputs:{...E,uState:e.convState[0]},uniforms:{...C,uM:{int:N}},output:P,rect:{x:0,y:0,width:g,height:f-1}})}e.convState.reverse(),this.gpu.run({name:"linear",program:this.gpu.program(po(h)),inputs:{uQKV:c.qkv},uniforms:{uK4:{int:d}},output:k?.qk??c.qk,rect:{x:0,y:0,width:2*d,height:n}});let F={keyHeadDim:h,valueHeadDim:l},R={uK4:{int:d},uH4:{int:p}};if(y)await this.recurrenceChunks(e,n,x,s,r,k);else for(let N=0;N<n;N++){let P={uS:e.state[0],uQK:c.qk,uQKV:c.qkv,uG:c.gates},D={x:0,y:N,width:m,height:1};if(this.mrt.lin)this.gpu.run({name:"recurrence",program:this.gpu.program(mo({...F,out:"both"})),inputs:P,uniforms:R,output:[c.delta,c.o],rect:D});else for(let[M,I]of[["delta",c.delta],["o",c.o]])this.gpu.run({name:"recurrence",program:this.gpu.program(mo({...F,out:M})),inputs:P,uniforms:R,output:I,rect:D});this.gpu.run({name:"recurrence",program:this.gpu.program(wo(F)),inputs:{uS:e.state[0],uQK:c.qk,uDelta:c.delta,uG:c.gates},uniforms:{...R,uRow:{int:N}},output:e.state[1],rect:{x:0,y:0,width:m,height:h}}),e.state.reverse(),N+1===r&&this.saving?.push(this.copyOf(e.state[0])),N+1===this.prefixSaving?.row&&this.prefixSaving.state.linear.push(this.copyOf(e.state[0])),s&&await this.charge(4*a.V*h)}return this.gpu.run({name:"linear",program:_(ws(l)),inputs:{...E,uO:k?this.linearDraftOutput():c.o,uNorm:e.norm},uniforms:{...C,uZ:{int:g},uEps:this.config.normEps},output:c.out,rect:{x:0,y:0,width:m/2,height:n}}),this.project(c.out,e.outProj,u.opOut,n)}fusesLinear(e,n){let i=this.linDims();if(!i||A.fuseLinear<=0||!this.mrt.linFused)return!1;let s=i.l;return n===1&&s.keyHeadDim===s.valueHeadDim&&s.numKeyHeads===s.numValueHeads&&e.inProj.groups+e.ba.groups<=this.buffers.partial.width}async linearFused(e,n,i){let s=this.linDims(),r=this.buffers,o=r.lin;if(!s||!o)throw new Error("The model's config has no Gated DeltaNet shapes.");let a=o.small,u=s.l.keyHeadDim,c=s.l.valueHeadDim,h=s.l.convKernel,l=s.H/4,f=s.K/4,p=s.V/4,d=s.C/4,m=this.partials(),g=e.inProj.groups,w=this.splitPartials(i.a,e.ba,n,i.norm,g),v=this.splitPartials(i.a,e.inProj,n,i.norm),x={uSplitIn:{int:v},...this.pairIn(m)},k=b=>this.gpu.program(this.fromSplit(b,["uIn"],v));this.gpu.run({name:"linear",program:k(go(h)),inputs:{uIn:m,uState:e.convState[0],uConv:e.kernel},uniforms:{...x,uM:{int:n}},output:[a.qkv,e.convState[1]],rect:{x:0,y:0,width:d,height:h-1}}),e.convState.reverse();let y={keyHeadDim:u,valueHeadDim:c};return A.nativeRecurrence>0&&"nativeProgram"in this.gpu&&u%A.recurrenceRows===0&&u/A.recurrenceRows<=64?(this.gpu.run({name:"recurrence",program:this.gpu.nativeProgram(this.recurrenceSpecOf(y)),inputs:{uS:e.state[0],uQKV:a.qkv,uBA:m,uA:e.a,uDt:e.dtBias},uniforms:{uK4:{int:f},uH4:{int:l},uBAx:{int:g},uSplitIn:{int:w}},output:[a.o,e.state[1]],rect:{x:0,y:0,width:p,height:n}}),e.state.reverse(),this.gpu.run({name:"linear",program:k(ws(c)),inputs:{uIn:m,uO:a.o,uNorm:e.norm},uniforms:{...x,uZ:{int:d},uEps:this.config.normEps},output:o.out,rect:{x:0,y:0,width:p/2,height:n}}),this.project(o.out,e.outProj,r.opOut,n)):(this.gpu.run({name:"recurrence",program:this.gpu.program(Bc(y)),inputs:{uS:e.state[0],uQKV:a.qkv,uBA:m,uA:e.a,uDt:e.dtBias},uniforms:{uK4:{int:f},uH4:{int:l},uBAx:{int:g},uSplitIn:{int:w}},output:[a.delta,a.o,a.k,a.decay],rect:{x:0,y:0,width:p,height:n}}),this.gpu.run({name:"recurrence",program:this.gpu.program(wo({...y,texelDecay:!0})),inputs:{uS:e.state[0],uQK:a.k,uDelta:a.delta,uG:a.decay},uniforms:{uK4:{int:0},uH4:{int:l},uRow:{int:0}},output:e.state[1],rect:{x:0,y:0,width:p,height:u}}),e.state.reverse(),this.gpu.run({name:"linear",program:k(ws(c)),inputs:{uIn:m,uO:a.o,uNorm:e.norm},uniforms:{...x,uZ:{int:d},uEps:this.config.normEps},output:o.out,rect:{x:0,y:0,width:p/2,height:n}}),this.project(o.out,e.outProj,r.opOut,n))}async recurrenceChunks(e,n,i,s,r,o){let a=this.linDims(),u=this.buffers.lin;if(!a||!u)throw new Error("The model's config has no Gated DeltaNet shapes.");let c=this.linChunkBuffers(i),h=o?{...c,cum:o.cum}:c,l=o?.qk??u.qk,f=o?.delta??u.delta,p=o?this.linearDraftOutput():u.o,d=a.l.keyHeadDim,m=a.l.valueHeadDim,g=a.H/4,w=a.K/4,v=a.V/4,x=this.mrt.lin,k=a.H*i/4,y=r&&r%i||i,b=(F,R,N,P,D={},M,I=1)=>this.gpu.run({name:"recurrence",program:this.gpu.program(F),inputs:R,uniforms:{uK4:{int:w},uH4:{int:g},uFirst:{int:y},...D},output:N,rect:M??{x:0,y:0,width:P,height:n},work:I});b(Dc(i),{uG:u.gates},h.cum,g);let S={uQK:l,uG:u.gates,uCum:h.cum};if(x)b(xo({keyHeadDim:d,chunk:i,out:"both"}),S,[h.a,h.p],k);else for(let[F,R]of[["a",h.a],["p",h.p]])b(xo({keyHeadDim:d,chunk:i,out:F}),S,R,k);b(vo(i),{uA:h.a},h.t,k,{},void 0,i);let $={keyHeadDim:d,valueHeadDim:m,chunk:i},T={uT:h.t,uQK:l,uQKV:u.qkv,uG:u.gates,uCum:h.cum},O={uP:h.p,uU:h.u,uW:h.w,uQK:l,uCum:h.cum};x&&d===m?(b(xs({...$,out:"both"}),T,[h.u,h.w],v,{},void 0,i),b(vs({...$,out:"both"}),O,[h.oi,h.qp],v,{},void 0,i)):(b(xs({...$,out:"u"}),T,h.u,v,{},void 0,i),b(xs({...$,out:"w"}),T,h.w,w,{},void 0,i),b(vs({...$,out:"oi"}),O,h.oi,v,{},void 0,i),b(vs({...$,out:"q"}),O,h.qp,w,{},void 0,i));let L={keyHeadDim:d,valueHeadDim:m},_=this.prefixSaving?.row,E=!o&&A.chunkLoop>0&&x&&"nativeProgram"in this.gpu?this.chunkLoopSpec({...L,chunk:i}):null,C=F=>Math.min(F+(F===0?y:i),n);for(let F=0;F<n;){if(E&&"nativeProgram"in this.gpu){let M=F;for(;M<n&&!(_!==void 0&&M<_&&_<C(M))&&(M=C(M),!(M===r||M===_)););if(M>F){this.gpu.run({name:"recurrence",program:this.gpu.nativeProgram(E),inputs:{uS:e.state[0],uU:h.u,uW:h.w,uOi:h.oi,uQp:h.qp,uQK:l,uCum:h.cum},uniforms:{uK4:{int:w},uC0:{int:F},uC1:{int:M},uFirst:{int:y}},output:[u.o,e.state[1]],rect:{x:0,y:F,width:v,height:M-F},work:d}),e.state.reverse(),M===r&&this.saving?.push(this.copyOf(e.state[0])),M===_&&this.prefixSaving.state.linear.push(this.copyOf(e.state[0])),s&&await this.charge(3*a.V*d*(M-F)),F=M;continue}}let R=C(F),N={uS:e.state[0],uU:h.u,uW:h.w,uOi:h.oi,uQp:h.qp},P={x:0,y:F,width:v,height:R-F};if(x)b(Ti({...L,out:"both"}),N,[f,p],v,{},P,d);else for(let[M,I]of[["delta",f],["o",p]])b(Ti({...L,out:M}),N,I,v,{},P,d);let D=this.prefixSaving?.row;if(D!==void 0&&F<D&&D<R){let M=this.f32(a.V,d);this.prefixSaving.state.linear.push(M),b(ys(L),{uS:e.state[0],uQK:l,uDelta:f,uCum:h.cum},M,v,{uC0:{int:F},uC1:{int:D}},{x:0,y:0,width:v,height:d},D-F)}b(ys(L),{uS:e.state[0],uQK:l,uDelta:f,uCum:h.cum},e.state[1],v,{uC0:{int:F},uC1:{int:R}},{x:0,y:0,width:v,height:d},R-F),e.state.reverse(),R===r&&this.saving?.push(this.copyOf(e.state[0])),R===D&&this.prefixSaving.state.linear.push(this.copyOf(e.state[0])),s&&await this.charge(3*a.V*d*(R-F)),F=R}}perLayer=null;perLayerSource=null;perLayerRead=new Map;async perLayerRows(e){let n=this.perLayer,i=this.perLayerSource,s=this.config;if(!n||!s.perLayer)throw new Error("The model's weights have no per-layer embeddings.");if(!i)throw new Error("The model's per-layer embeddings have no file to be read from (Engine.perLayerSource).");let r=s.perLayer.dim*(s.perLayer.layers??s.numLayers),o={name:"per_layer_token_embd.weight",dims:[r,1],type:n.table.type,offset:0,byteLength:n.table.rowBytes},a=new Set;for(let h=0;h<e.length;h++){let l=Math.min(Math.max(e[h],0),n.table.rows-1);this.perLayerRead.has(l)||a.add(l)}let u=new Map;await Promise.all([...a].map(async h=>{let l=await i.read(n.table.offset+h*n.table.rowBytes,n.table.rowBytes),f=new Float32Array(r);Fn(o,l,1,f),i.recycle?.(l.buffer),u.set(h,f)}));let c=new Float32Array(e.length*r);for(let h=0;h<e.length;h++){let l=Math.min(Math.max(e[h],0),n.table.rows-1),f=u.get(l)??this.perLayerRead.get(l);if(!f)throw new Error("A per-layer row wasn't read.");c.set(f,h*r)}for(let[h,l]of u)this.perLayerRead.set(h,l);for(let h of this.perLayerRead.keys()){if(this.perLayerRead.size<=o2)break;this.perLayerRead.delete(h)}return c}reading(e,n,i,s=this.partials()){let r=i?s:n;return{program:o=>this.gpu.program(i?this.fromSplit(o,[e],i):this.readPair(o,e,r)),inputs:{[e]:r,...!i&&this.quadInputs(e,r)},uniforms:{uSplitIn:{int:i},...this.pairIn(r)}}}async streamSite(e,n,i){let s=this.config,r=this.buffers,o=r.streams;if(!o||!s.streams)throw new Error("The model's config has no residual streams.");let a=s.hiddenSize/4,u=s.streams.count*a,c=this.storedQuants(e.fn);if(A.streamNative>0&&i<=he&&c&&this.workgroupFusions()&&!e.fn.zeros&&e.fn.bits!==6&&e.fn.groups>=5&&e.fn.groups<=o.picked.width&&"nativeProgram"in this.gpu&&Yr({texels:a,streams:s.streams.count})){let d=this.gpu,m=e.fn.bits===8?8:4,g=`f32 ${m} ${e.fn.packed}`,w=this.bufferSpecs.get(g);return w||this.bufferSpecs.set(g,w=Xr({normed:!1,f32:!0,wg:A.bufferMatvecThreads,format:"rgba32float",bits:m,zeros:e.fn.packed})),this.gpu.run({name:"matmul",program:d.nativeProgram(w),inputs:{uA:o.s[0],uS:e.fn.scales,uW:c},uniforms:{uKb:{int:e.fn.blocks},uH:{int:e.fn.rowsPerColumn},uRowTexels:{int:e.fn.rowTexels},uWidth:{int:e.fn.quants.width},uAOff:{int:0},uROff:{int:0},uTexels:{int:a},uParts:{int:1},uEps:s.normEps},output:o.picked,rect:{x:0,y:0,width:e.fn.groups,height:i}}),this.siteSpec??=Xu({texels:a}),this.gpu.run({name:"streams",program:d.nativeProgram(this.siteSpec),inputs:{uS:o.s[0],uMix:o.picked,uBase:e.base,uChart:e.chart,uNorm:n},uniforms:{uEps:s.normEps,uStreamEps:s.streams.eps},output:[r.normed,o.coef],rect:{x:0,y:0,width:1,height:i}}),r.normed}let h=i<=he&&A.streamInline>0;h?this.gpu.run({name:"streams",program:this.gpu.program(rl(Math.ceil(a/ni))),inputs:{uS:o.s[0]},uniforms:{uScale:1/ld,uT:{int:a}},output:o.flat,rect:{x:0,y:0,width:u/2+3*ni,height:i}}):this.normToH2(o.s[0],o.ones,o.flat,i,-1,!1,u,s.streams.eps);let l=!h&&A.streamSplit>0&&i*A.maxSplit<=o.selector.height,f=l?this.splitPartials(o.flat,e.fn,i,void 0,0,o.selector):await this.project(o.flat,e.fn,o.mixes,i),p=this.reading("uMix",o.mixes,f,l?o.selector:void 0);return this.gpu.run({name:"streams",program:p.program(sl(h)),inputs:{...p.inputs,uBase:e.base,uChart:e.chart,...h&&{uFlat:o.flat}},uniforms:{...p.uniforms,...h&&{uT:{int:a},uEps:s.streams.eps,uPrescale:1/ld}},output:o.coef,rect:{x:0,y:0,width:h?9:6,height:i}}),h?(this.gpu.run({name:"streams",program:this.gpu.program(ol),inputs:{uS:o.s[0],uCoef:o.coef,uNorm:n},uniforms:{uT:{int:a},uEps:s.normEps},output:r.normed,rect:{x:0,y:0,width:a/2,height:i}}),r.normed):(this.gpu.run({name:"streams",program:this.gpu.program(al),inputs:{uS:o.s[0],uCoef:o.coef},uniforms:{uT:{int:a}},output:r.residual[1],rect:{x:0,y:0,width:a,height:i}}),this.normToH2(r.residual[1],n,r.normed,i,-1,!1),r.normed)}siteSpec;streamMix(e,n,i){let s=this.config,r=this.buffers.streams;if(!r||!s.streams)throw new Error("The model's config has no residual streams.");let o=s.hiddenSize/4,a=this.reading("uY",e,n);this.gpu.run({name:"streams",program:a.program(ul),inputs:{...a.inputs,uS:r.s[0],uCoef:r.coef},uniforms:{...a.uniforms,uT:{int:o}},output:r.s[1],rect:{x:0,y:0,width:s.streams.count*o,height:i}}),r.s.reverse()}async forwardStreams(e,n,i,s,r,o){let a=this.config,u=this.buffers,c=u.streams,h=this.perLayer;if(!c||!a.streams||!h||!a.perLayer)throw new Error("The model's weights have no residual streams or per-layer embeddings.");let l=e.length,f=a.hiddenSize,p=f/4,d=a.streams.count,m=a.perLayer.dim,g=m*(a.perLayer.layers??a.numLayers)/4,w=async(b,S,$,T,O=!1)=>{i&&await i(b,S,async()=>{let L=$;return O&&(this.gpu.run({program:this.gpu.program(Tn),inputs:{uX:$},output:this.debugTexture(),rect:{x:0,y:0,width:T/4,height:l}}),L=this.debugTexture()),{data:await this.gpu.read(L,{x:0,y:0,width:T/4,height:l}),rows:l,dims:T,offset:n}})},v=c.s[1];this.gpu.write(v,{x:0,y:0,width:g,height:l},{format:q.RGBA,type:q.FLOAT,pixels:await this.perLayerRows(e)}),this.gpu.run({name:"streams",program:this.gpu.program(il),inputs:{uX:u.residual[0]},output:u.normed,rect:{x:0,y:0,width:f/8,height:l}});let x=await this.project(u.normed,h.proj,u.gateUp,l),k=this.reading("uProj",u.gateUp,x);this.gpu.run({name:"streams",program:k.program(fl(m)),inputs:{...k.inputs,uTable:v,uNorm:h.norm},uniforms:{...k.uniforms,uEps:a.normEps},output:c.inputs,rect:{x:0,y:0,width:g,height:l},work:m/4}),await w(-1,"per_layer_inputs",c.inputs,4*g),this.gpu.run({name:"streams",program:this.gpu.program(nl),inputs:{uX:u.residual[0]},uniforms:{uT:{int:p}},output:c.s[0],rect:{x:0,y:0,width:d*p,height:l}});for(let b=0;b<this.layers.length;b++){let S=this.layers[b];if(!S.mix||!S.perLayer)throw new Error("A layer has no stream mixing or per-layer embedding.");let $=b>0&&r>0&&this.gpu.readsPerSlice>0&&b%r===0;s?await this.charge(0):($&&await this.gpu.pace(2,!0,0,r),(!this.gpu.groupsDecode||r<=0||this.gpu.readsPerSlice<=0)&&A.flushLayers>0&&b>0&&b%A.flushLayers===0&&this.gpu.flush());let T=await this.streamSite(S.mix.operator,S.operatorNorm,l);await w(b,"attn_in",u.normed,f,!0);let O=0;if(S.linear)O=await this.deltaAttend(S.linear,l,T,s,o,l<=he&&!i);else if(S.attention&&S.latent)O=await this.latentAttend(S.attention,S.latent,l,n,T,s,i&&((P,D)=>i(b,P,D)));else throw new Error("A layer has neither Raon Delta Attention nor latent attention.");this.streamMix(O?this.partials():u.opOut,O,l),await w(b,"after_attn",c.s[0],d*f);let L=await this.streamSite(S.mix.ffn,S.ffnNorm,l);if(l<=he){let P=this.splitPartials(L,S.gateUp,l);this.gpu.run({name:"swiglu",program:this.gpu.program(Mi(Jr,P)),inputs:{uP:this.partials()},uniforms:{uSplitIn:{int:P},uHalf:{int:a.intermediateSize/4}},output:u.act,rect:{x:0,y:0,width:a.intermediateSize/8,height:l}})}else await this.matmul(L,S.gateUp,u.gateUp,l),this.gpu.run({name:"swiglu",program:this.gpu.program(this.readPair(io,"uGU",u.gateUp)),inputs:{uGU:u.gateUp,...this.quadInputs("uGU",u.gateUp)},uniforms:{uHalf:{int:a.intermediateSize/4},...this.pairIn(u.gateUp)},output:u.act,rect:{x:0,y:0,width:a.intermediateSize/8,height:l}});let _=await this.project(u.act,S.down,u.ffnOut,l);this.streamMix(_?this.partials():u.ffnOut,_,l),await w(b,"after_ffn",c.s[0],d*f),this.gpu.run({name:"streams",program:this.gpu.program(hl),inputs:{uS:c.s[0]},uniforms:{uT:{int:p}},output:u.normed,rect:{x:0,y:0,width:f/8,height:l}});let E=await this.project(u.normed,S.perLayer.gate,c.gate,l),C=this.reading("uG",c.gate,E);this.gpu.run({name:"streams",program:C.program(pl),inputs:{...C.inputs,uInputs:c.inputs},uniforms:{...C.uniforms,uOff:{int:b*m/4}},output:c.gated,rect:{x:0,y:0,width:m/8,height:l}});let F=await this.project(c.gated,S.perLayer.proj,u.ffnOut,l),R=F?this.partials():u.ffnOut;this.rms(R,0,l,F);let N=this.reading("uY",R,F);this.gpu.run({name:"streams",program:this.gpu.program(hn(F?this.fromSplit(yo,["uY"],F):this.readPair(yo,"uY",R),this.parts)),inputs:{...N.inputs,uS:c.s[0],uR:u.rms,uNorm:S.perLayer.norm},uniforms:{...N.uniforms,uT:{int:p},uROff:{int:0},uTexels:{int:p},uParts:{int:this.parts},uEps:a.normEps},output:c.s[1],rect:{x:0,y:0,width:d*p,height:l}}),c.s.reverse(),await w(b,"streams_out",c.s[0],d*f),s&&(this.unpaced+=l*this.layerWork(b))}let y={uT:{int:p},uScale:1/d};return this.gpu.run({name:"streams",program:this.gpu.program(cl),inputs:{uS:c.s[0]},uniforms:y,output:u.residual[0],rect:{x:0,y:0,width:p,height:l}}),this.gpu.run({name:"streams",program:this.gpu.program(ll),inputs:{uS:c.s[0]},uniforms:{...y,uTexels:{int:p},uChunk:{int:Math.ceil(p/this.parts)},uBase:{int:p}},output:u.residual[0],rect:{x:p,y:0,width:this.parts,height:l}}),await w(this.layers.length-1,"l_out",u.residual[0],f),this.headScaled=!1,this.position+=l,l-1}async deltaAttend(e,n,i,s,r,o=!1){let a=this.linDims(),u=this.buffers,c=u.lin,h=a?.l.keyDecay;if(!a||!c||!h||!c.rank||!e.decay)throw new Error("The model's config has no Raon Delta Attention shapes.");if(o&&r===void 0&&!this.prefixSaving&&this.fusesDelta(e,n))return this.deltaFused(e,n,i);let l=a.l.keyHeadDim,f=a.l.valueHeadDim,p=a.l.convKernel,d=a.H/4,m=a.K/4,g=a.V/4,w=a.C/4,v=A.linChunk,x=this.chunkedRecurrence&&v>0&&v%4===0&&n>=Math.max(2,A.linChunkMin)&&a.l.numKeyHeads===a.l.numValueHeads,k=await this.project(i,e.ba,c.ba,n),y=this.reading("uBA",c.ba,k);this.gpu.run({name:"linear",program:y.program(dl(d,h.rank/4)),inputs:y.inputs,uniforms:{...y.uniforms,uBAx:{int:0}},output:c.gates,rect:{x:0,y:0,width:2*d,height:n}}),this.gpu.run({name:"linear",program:y.program(bo),inputs:y.inputs,uniforms:{...y.uniforms,uBAx:{int:0}},output:c.rank,rect:{x:0,y:0,width:h.rank/8,height:n}});let b=await this.project(c.rank,e.decay,c.inProj,n),S=this.reading("uFB",c.inProj,b);this.gpu.run({name:"linear",program:S.program(ko(!1)),inputs:{...S.inputs,uDt:e.dtBias},uniforms:{...S.uniforms,uX0:{int:2*d},uFBx:{int:0},uLower:h.lowerBound},output:c.gates,rect:{x:2*d,y:0,width:m,height:n}});let $=await this.project(i,e.inProj,c.inProj,n),T=this.reading("uIn",c.inProj,$);if(this.prefixSaving){let _=this.f32(a.C,p-1);this.prefixSaving.state.linear.push(_),this.gpu.run({name:"linear",program:T.program(ti(p)),inputs:{...T.inputs,uState:e.convState[0]},uniforms:{...T.uniforms,uM:{int:this.prefixSaving.row}},output:_,rect:{x:0,y:0,width:w,height:p-1}})}this.gpu.run({name:"linear",program:T.program(fo(p)),inputs:{...T.inputs,uState:e.convState[0],uConv:e.kernel},uniforms:T.uniforms,output:c.qkv,rect:{x:0,y:0,width:w,height:n}});for(let _ of[n,...r!==void 0?[r]:[]]){let E=_===r?this.f32(a.C,p-1):e.convState[1];_===r&&this.saving?.push(E),this.gpu.run({name:"linear",program:T.program(ti(p)),inputs:{...T.inputs,uState:e.convState[0]},uniforms:{...T.uniforms,uM:{int:_}},output:E,rect:{x:0,y:0,width:w,height:p-1}})}e.convState.reverse(),this.gpu.run({name:"linear",program:this.gpu.program(po(l,!0)),inputs:{uQKV:c.qkv},uniforms:{uK4:{int:m}},output:c.qk,rect:{x:0,y:0,width:2*m,height:n}});let O={keyHeadDim:l,valueHeadDim:f},L={uK4:{int:m},uH4:{int:d}};if(x)await this.deltaChunks(e,n,v,s,r);else for(let _=0;_<n;_++){let E={uS:e.state[0],uQK:c.qk,uQKV:c.qkv,uG:c.gates},C={x:0,y:_,width:g,height:1};if(this.mrt.lin)this.gpu.run({name:"recurrence",program:this.gpu.program(_o({...O,out:"both"})),inputs:E,uniforms:L,output:[c.delta,c.o],rect:C});else for(let[F,R]of[["delta",c.delta],["o",c.o]])this.gpu.run({name:"recurrence",program:this.gpu.program(_o({...O,out:F})),inputs:E,uniforms:L,output:R,rect:C});this.gpu.run({name:"recurrence",program:this.gpu.program(wl(O)),inputs:{uS:e.state[0],uQK:c.qk,uDelta:c.delta,uG:c.gates},uniforms:{...L,uRow:{int:_}},output:e.state[1],rect:{x:0,y:0,width:g,height:l}}),e.state.reverse(),_+1===r&&this.saving?.push(this.copyOf(e.state[0])),_+1===this.prefixSaving?.row&&this.prefixSaving.state.linear.push(this.copyOf(e.state[0])),s&&await this.charge(4*a.V*l)}return this.gpu.run({name:"linear",program:T.program($o(f)),inputs:{...T.inputs,uO:c.o,uNorm:e.norm},uniforms:{...T.uniforms,uZ:{int:w},uEps:this.config.normEps},output:c.out,rect:{x:0,y:0,width:g/2,height:n}}),this.project(c.out,e.outProj,u.opOut,n)}fusesDelta(e,n){let i=this.linDims();if(!i||!e.decay||A.fuseLinear<=0||!this.mrt.linFused)return!1;let s=i.l;return n===1&&s.keyHeadDim===s.valueHeadDim&&s.numKeyHeads===s.numValueHeads&&e.inProj.groups+e.ba.groups+e.decay.groups<=this.buffers.partial.width}async deltaFused(e,n,i){let s=this.linDims(),r=this.buffers,o=r.lin,a=s?.l.keyDecay;if(!s||!o||!a||!o.rank||!e.decay)throw new Error("The model's config has no Raon Delta Attention shapes.");let u=o.small,c=s.l.keyHeadDim,h=s.l.valueHeadDim,l=s.l.convKernel,f=s.H/4,p=s.K/4,d=s.V/4,m=s.C/4,g=this.partials(),w=e.inProj.groups,v=w+e.ba.groups,x=this.splitPartials(i,e.ba,n,void 0,w),k=this.splitPartials(i,e.inProj,n),y=this.reading("uBA",g,x);this.gpu.run({name:"linear",program:y.program(bo),inputs:y.inputs,uniforms:{...y.uniforms,uBAx:{int:w}},output:o.rank,rect:{x:0,y:0,width:a.rank/8,height:n}});let b=this.splitPartials(o.rank,e.decay,n,void 0,v),S=this.reading("uFB",g,b);this.gpu.run({name:"linear",program:S.program(ko(!0)),inputs:{...S.inputs,uDt:e.dtBias},uniforms:{...S.uniforms,uX0:{int:0},uFBx:{int:v},uLower:a.lowerBound},output:u.decay,rect:{x:0,y:0,width:p,height:n}});let $=this.reading("uIn",g,k);this.gpu.run({name:"linear",program:$.program(go(l)),inputs:{...$.inputs,uState:e.convState[0],uConv:e.kernel},uniforms:{...$.uniforms,uM:{int:n}},output:[u.qkv,e.convState[1]],rect:{x:0,y:0,width:m,height:l-1}}),e.convState.reverse();let T={keyHeadDim:c,valueHeadDim:h};return this.gpu.run({name:"recurrence",program:this.gpu.program(ml(T)),inputs:{uS:e.state[0],uQKV:u.qkv,uBA:g,uDecay:u.decay},uniforms:{uK4:{int:p},uH4:{int:f},uBAx:{int:w+a.rank/4},uSplitIn:{int:x}},output:[u.delta,u.o,u.k],rect:{x:0,y:0,width:d,height:n}}),this.gpu.run({name:"recurrence",program:this.gpu.program(gl(T)),inputs:{uS:e.state[0],uK:u.k,uDelta:u.delta,uDecay:u.decay},uniforms:{uRow:{int:0}},output:e.state[1],rect:{x:0,y:0,width:d,height:c}}),e.state.reverse(),this.gpu.run({name:"linear",program:$.program($o(h)),inputs:{...$.inputs,uO:u.o,uNorm:e.norm},uniforms:{...$.uniforms,uZ:{int:m},uEps:this.config.normEps},output:o.out,rect:{x:0,y:0,width:d/2,height:n}}),this.project(o.out,e.outProj,r.opOut,n)}async deltaChunks(e,n,i,s,r){let o=this.linDims(),a=this.buffers.lin;if(!o||!a)throw new Error("The model's config has no Raon Delta Attention shapes.");let u=this.linChunkBuffers(i),c=o.l.keyHeadDim,h=o.l.valueHeadDim,l=o.H/4,f=o.K/4,p=o.V/4,d=this.mrt.lin,m=o.H*i/4,g=r&&r%i||i,w=($,T,O,L,_={},E,C=1)=>this.gpu.run({name:"recurrence",program:this.gpu.program($),inputs:T,uniforms:{uK4:{int:f},uH4:{int:l},uFirst:{int:g},..._},output:O,rect:E??{x:0,y:0,width:L,height:n},work:C});w(xl(i),{uG:a.gates},u.cum,f,{},void 0,i);let v={uQK:a.qk,uG:a.gates,uCum:u.cum};if(d)w(So({keyHeadDim:c,chunk:i,out:"both"}),v,[u.a,u.p],m,{},void 0,c);else for(let[$,T]of[["a",u.a],["p",u.p]])w(So({keyHeadDim:c,chunk:i,out:$}),v,T,m,{},void 0,c);w(vo(i),{uA:u.a},u.t,m,{},void 0,i);let x={keyHeadDim:c,valueHeadDim:h,chunk:i},k={uT:u.t,uQK:a.qk,uQKV:a.qkv,uG:a.gates,uCum:u.cum},y={uP:u.p,uU:u.u,uW:u.w,uQK:a.qk,uCum:u.cum};d&&c===h?(w(_s({...x,out:"both"}),k,[u.u,u.w],p,{},void 0,i),w($s({...x,out:"both"}),y,[u.oi,u.qp],p,{},void 0,i)):(w(_s({...x,out:"u"}),k,u.u,p,{},void 0,i),w(_s({...x,out:"w"}),k,u.w,f,{},void 0,i),w($s({...x,out:"oi"}),y,u.oi,p,{},void 0,i),w($s({...x,out:"q"}),y,u.qp,f,{},void 0,i));let b={keyHeadDim:c,valueHeadDim:h},S=$=>Math.min($+($===0?g:i),n);for(let $=0;$<n;){let T=S($),O={uS:e.state[0],uU:u.u,uW:u.w,uOi:u.oi,uQp:u.qp},L={x:0,y:$,width:p,height:T-$};if(d)w(Ti({...b,out:"both"}),O,[a.delta,a.o],p,{},L,c);else for(let[F,R]of[["delta",a.delta],["o",a.o]])w(Ti({...b,out:F}),O,R,p,{},L,c);let _={uS:e.state[0],uQK:a.qk,uDelta:a.delta,uCum:u.cum},E={x:0,y:0,width:p,height:c},C=this.prefixSaving?.row;if(C!==void 0&&$<C&&C<T){let F=this.f32(o.V,c);this.prefixSaving.state.linear.push(F),w(Ao(b),_,F,p,{uC0:{int:$},uC1:{int:C}},E,C-$)}w(Ao(b),_,e.state[1],p,{uC0:{int:$},uC1:{int:T}},E,T-$),e.state.reverse(),T===r&&this.saving?.push(this.copyOf(e.state[0])),T===C&&this.prefixSaving.state.linear.push(this.copyOf(e.state[0])),s&&await this.charge(3*o.V*c*(T-$)),$=T}}async latentAttend(e,n,i,s,r,o,a){let u=this.config,c=this.buffers,h=c.streams,l=u.latent;if(!l||!h?.queryLatent||!h.latentGate||!h.latentOut)throw new Error("The model's config has no latent attention shapes.");let f=u.numHeads*u.headDim,p=l.heads*l.valueDim/8,d=await this.project(r,e.qkvg,c.qkvg,i),m=this.reading("uIn",c.qkvg,d);this.gpu.run({name:"heads",program:m.program(vl(l.queryRank)),inputs:{...m.inputs,uNorm:e.qNorm},uniforms:{...m.uniforms,uEps:l.eps},output:h.queryLatent,rect:{x:0,y:0,width:l.queryRank/8,height:i}});let g=(l.queryRank+l.rank+l.shared)/4,w=d>0&&A.fuseLinear>0&&e.qkvg.groups+n.qB.groups<=c.partial.width;w||this.gpu.run({name:"heads",program:m.program(bl),inputs:m.inputs,uniforms:{...m.uniforms,uBase:{int:g}},output:h.latentGate,rect:{x:0,y:0,width:p,height:i}});let v=this.kvWidth(),x=2**this.kvShift;for(let $=0;$<i;){let T=s+$,O=T%x,L=Math.floor(T/x)*v,_=Math.min(i-$,x-O);this.gpu.run({name:"heads",program:m.program(yl({rank:l.rank,shared:l.shared})),inputs:{...m.inputs,uNorm:e.kNorm},uniforms:{...m.uniforms,uBase:{int:l.queryRank/4},uRowOffset:{int:O-$},uXOff:{int:L},uEps:l.eps},output:e.kv,rect:{x:L,y:O,width:v,height:_}}),$+=_}let k=w?e.qkvg.groups:0,y=w?this.splitPartials(h.queryLatent,n.qB,i,void 0,k):await this.project(h.queryLatent,n.qB,c.gateUp,i),b=this.reading("uQ",c.gateUp,y);if(this.gpu.run({name:"heads",program:b.program(kl({rank:l.rank,shared:l.shared,keyDim:l.keyDim})),inputs:{...b.inputs,uKB:n.kB},uniforms:{...b.uniforms,uScale:u.attentionScale??1/Math.sqrt(l.keyDim),uQx:{int:k}},output:c.q,rect:{x:0,y:0,width:f/4,height:i},work:(l.keyDim-l.shared)/4}),await this.attention(e,"full_attention",i,s,0,c.qkvg,o,!1),await this.attentionRecheck(e,"full_attention",i,s,0,c.qkvg,!1),a){await a("q",async()=>({data:await this.gpu.read(c.q,{x:0,y:0,width:f/4,height:i}),rows:i,dims:f,offset:s})),await a("attn_out",async()=>(this.gpu.run({program:this.gpu.program(Tn),inputs:{uX:c.attnOut},output:this.debugTexture(),rect:{x:0,y:0,width:f/4,height:i}}),{data:await this.gpu.read(this.debugTexture(),{x:0,y:0,width:f/4,height:i}),rows:i,dims:f,offset:s}));let $=s+i;$<=x&&await a("kv",async()=>{let T=2*u.headDim/4;return(this.kvDebug?.width!==T||this.kvDebug.height<$)&&(this.kvDebug&&this.gpu.delete(this.kvDebug),this.kvDebug=this.f32(2*u.headDim,Math.max($,this.capacity))),this.gpu.run({program:this.gpu.program(Tn),inputs:{uX:e.kv},output:this.kvDebug,rect:{x:0,y:0,width:T,height:$}}),{data:await this.gpu.read(this.kvDebug,{x:0,y:0,width:T,height:$}),rows:$,dims:2*u.headDim,offset:0}})}let S={rank:l.rank,shared:l.shared,valueDim:l.valueDim};return this.gpu.run({name:"heads",program:w?m.program(Eo({...S,gate:"projection"})):this.gpu.program(Eo({...S,gate:"h2"})),inputs:w?{...m.inputs,uA:c.attnOut,uVB:n.vB}:{uA:c.attnOut,uVB:n.vB,uGate:h.latentGate},...w&&{uniforms:{...m.uniforms,uBase:{int:g}}},output:h.latentOut,rect:{x:0,y:0,width:p,height:i},work:l.rank/8}),this.project(h.latentOut,e.o,c.opOut,i)}async forward(e,n){if(this.position+e.length>this.contextLength)throw new Error(`The cache holds ${this.contextLength} tokens; this would need ${this.position+e.length}.`);let i=0,s=0;for(let r of this.batchSizes(e.length)){let o=s;s+=r;let a=Array.from({length:r},(u,c)=>e[o+c]);i=await this.forwardBatch(a,n)}return this.logits(i)}batchSizes(e){let n=[],i=e;for(;i>this.capacity;)n.push(this.batchSize),i-=this.batchSize;return i>0&&n.push(i),n}async forwardNoLogits(e){if(this.position+e.length>this.contextLength)throw new Error(`The cache holds ${this.contextLength} tokens; this would need ${this.position+e.length}.`);await this.forwardBatch(Array.from(e),void 0)}async forwardHidden(e,n={}){if("compiling"in this.gpu&&this.gpu.compiling&&!this.gpu.deferPipelines&&await this.gpu.settlePipelines(),n.draft)return this.forwardDraft(Array.from(e));if(this.guessAt!==null)throw new Error("Forward while a guessed token is pending.");if(this.draft=null,this.position+e.length>this.contextLength)throw new Error(`The cache holds ${this.contextLength} tokens; this would need ${this.position+e.length}.`);let{saveAt:i,prefixAt:s,fullRows:r}=n;if(i!==void 0||s!==void 0){if(e.length>this.capacity||i!==void 0&&(!this.canSaveInside||!(i>0&&i<e.length))||s!==void 0&&(this.snapshotLimit<2||!(s>0&&s<e.length)))throw new Error(`Can't save an in-batch checkpoint for ${e.length} tokens.`);let u=s!==void 0&&s===i,c=+(i!==void 0)+ +(s!==void 0&&!u);this.dropSnapshots(this.snapshotLimit-c,c===1?i!==void 0?"anchor":"prefix":void 0);let h=this.position,l=s!==void 0&&!u?{conv:[],windows:[],linear:[]}:void 0;this.saving=i!==void 0?[]:null,this.prefixSaving=l?{row:s,state:l}:null;try{let f=await this.forwardBatch(Array.from(e),void 0,!1,i,r);if(i!==void 0){let p={conv:[],windows:[],linear:this.saving};this.keepSnapshot(h+i,p,!0),u&&this.keepSnapshot(h+i,p,"prefix")}return l&&this.keepSnapshot(h+s,l,"prefix"),f}catch(f){for(let p of this.saving??[])this.gpu.delete(p);throw l&&this.freeSnapshot(l),f}finally{this.saving=null,this.prefixSaving=null}}let o=0,a=0;for(let u of this.batchSizes(e.length)){let c=a;a+=u;let h=Array.from({length:u},(l,f)=>e[c+f]);o=await this.forwardBatch(h,void 0,!1,void 0,r)}return o}lastRowOnly=!1;draft=null;keepPrefixes=!1;async forwardDraft(e){if(!this.canDraft)throw new Error("This model's Gated DeltaNet layers can't read draft batches.");if(e.length>he)throw new Error(`A draft batch holds ${he} tokens at most.`);if(this.position+e.length>this.contextLength)throw new Error(`The cache holds ${this.contextLength} tokens; this would need ${this.position+e.length}.`);this.config.linear&&this.growHeadForDrafts();let n=this.position;this.keepPrefixes=!0;try{let i=await this.forwardBatch(e,void 0);return this.draft={pos0:n,rows:e.length},i}finally{this.keepPrefixes=!1}}accept(e){let n=this.draft;if(!n)throw new Error("No draft batch to accept tokens of.");if(this.draft=null,e<1||e>n.rows)throw new Error(`Can't keep ${e} of a ${n.rows}-token batch.`);if(e!==n.rows){if(e<n.rows){let i=this.config.convKernel-1;for(let s of this.layers)s.conv&&this.gpu.run({name:"conv",program:this.gpu.program(Jn),inputs:{uX:s.conv.prefixes},uniforms:{uOff:{int:(e-1)*i}},output:s.conv.state[0],rect:{x:0,y:0,width:s.conv.state[0].width,height:i}});this.replayLinear(e)}this.position=n.pos0+e}}replayLinear(e){let n=this.linDims();if(!n)return;let i=n.l.keyHeadDim,s={keyHeadDim:i,valueHeadDim:n.l.valueHeadDim};for(let{linear:r}of this.layers){if(!r)continue;let o=r.draftRows;if(!o)throw new Error("A Gated DeltaNet layer read no draft batch to go back in.");this.gpu.run({name:"recurrence",program:this.gpu.program(ys(s)),inputs:{uS:r.state[1],uQK:o.qk,uDelta:o.delta,uCum:o.cum},uniforms:{uK4:{int:n.K/4},uC0:{int:0},uC1:{int:e}},output:r.state[0],rect:{x:0,y:0,width:n.V/4,height:i},work:e}),this.gpu.run({name:"linear",program:this.gpu.program(Jn),inputs:{uX:o.conv},uniforms:{uOff:{int:e}},output:r.convState[0],rect:{x:0,y:0,width:n.C/4,height:n.l.convKernel-1}})}}headScaled=!1;guessedToken=-1;guessAt=null;get guessing(){return this.guessAt!==null}async forwardGuess(){if(this.position+1>this.contextLength||this.config.perLayer||this.draft&&this.config.linear)return;let e=this.position;await this.forwardBatch([0],void 0,!0),this.guessAt=e,this.gpu.flush()}async guessWhile(e){try{await this.forwardGuess()}catch(n){throw e.cancel(),n}}keepGuess(){this.guessAt=null}dropGuess(){if(this.guessAt!==null){for(let e of this.layers)e.conv?.state.reverse(),e.linear?.convState.reverse(),e.linear?.state.reverse();this.position=this.guessAt,this.guessAt=null}}allowedTokens=null;allowedEnabled=!1;allowedRows=0;allowedStride=0;setAllowedTokens(e){this.setAllowedTokenRows(e===null?null:[e])}setAllowedTokenRows(e){if(this.allowedEnabled=e!==null,this.allowedRows=e?.length??0,e===null)return;if(e.length===0)throw new Error("GPU schema masks must have at least one row.");let n=Math.ceil(this.config.vocabSize/32),i=Math.min(256,n);this.allowedStride=Math.ceil(n/i);let s=this.allowedStride*e.length;(!this.allowedTokens||this.allowedTokens.width!==i||this.allowedTokens.height<s)&&(this.allowedTokens&&this.gpu.delete(this.allowedTokens),this.allowedTokens=this.gpu.texture(q.R32UI,i,s));let r=new Uint32Array(i*s);for(let o=0;o<e.length;o++)r.set(e[o].subarray(0,n),o*i*this.allowedStride);this.gpu.write(this.allowedTokens,{x:0,y:0,width:i,height:s},{format:q.RED_INTEGER,type:q.UNSIGNED_INT,pixels:r})}maskStates=null;maskLimit=0;maskUpdate=null;setSeen(e,n){let i=this.buffers.mask,s=i.width*i.height;this.maskLimit=Math.min(n,s);let r=this.maskStates?.length===this.maskLimit?this.maskStates:new Uint8Array(this.maskLimit);r.fill(0);let o=new Uint8Array(s);o.fill(2,this.maskLimit);for(let a of e)Number.isInteger(a)&&a>=0&&a<this.maskLimit&&(o[a]=1,r[a]=1);this.maskStates=r,this.gpu.write(i,{x:0,y:0,width:i.width,height:i.height},{format:q.RED_INTEGER,type:q.UNSIGNED_BYTE,pixels:o}),Rr(o.buffer)}setSeenState(e,n){this.maskStates?.[e]!==2&&this.writeSeenState(e,n)}refuse(e){this.writeSeenState(e,2)}writeSeenState(e,n){let i=this.maskStates;if(!i||!Number.isInteger(e)||e<0||e>=this.maskLimit||i[e]===n)return;i[e]=n;let s=this.maskUpdate??=new Uint8Array(1);s[0]=n;let r=this.buffers.mask.width;this.gpu.write(this.buffers.mask,{x:e%r,y:Math.floor(e/r),width:1,height:1},{format:q.RED_INTEGER,type:q.UNSIGNED_BYTE,pixels:s})}markSeen(e){this.setSeenState(e,3)}async candidates(e,n,i,s=!1,r=0,o=!1){return(await this.pick(e,1,n,i,[],s,0,r,o))[0]}greedyOut=null;async argmax(e,n,i,s,r=!1,o=0){let a=this.config,u=this.buffers,c=await this.head(e,n,!1),h=Math.ceil(a.vocabSize/ut),l=this.nativePicks(s,h),f={uOutW:{int:Se},uPenalty:i,uAllowedEnabled:{int:this.allowedEnabled?1:0},uAllowedWidth:{int:this.allowedTokens?.width??1},uAllowedRows:{int:this.allowedRows},uAllowedStride:{int:this.allowedStride},uPresencePenalty:o,uLogitRows:{int:this.logitRows},uHeadSplit:{int:c.split},uHeadStride:{int:c.stride},...od(s),uPenaltyRow0:{int:0}};this.gpu.run({name:"pick",program:l?.max??this.gpu.program(ro),inputs:{uLogits:c.logits,uMask:u.mask,uAllowed:this.allowedTokens??u.mask},uniforms:f,output:u.chunkMax,rect:{x:0,y:0,width:h,height:n}}),r&&this.gpu.run({name:"pick",program:l?.argmax??this.gpu.program(ei(ps,h)),inputs:{uMax:u.chunkMax},uniforms:{uRow:{int:n-1}},output:u.ids,rect:{x:0,y:0,width:1,height:1}}),this.greedyOut??=this.gpu.texture(q.RGBA32F,1,he),this.gpu.run({name:"pick",program:l?.rows??this.gpu.program(ei(uc,h)),inputs:{uMax:u.chunkMax},output:this.greedyOut,rect:{x:0,y:0,width:1,height:n}});let p={x:0,y:0,width:1,height:n},d;if(r||A.blockingReads<=0){let g=this.gpu.readStart(this.greedyOut,p);r&&await this.guessWhile(g),d=await g()}else d=await this.gpu.readNow(this.greedyOut,p);let m=Int32Array.from({length:n},(g,w)=>Math.round(d[w*4]));return this.guessedToken=r?m[n-1]:-1,m}get logitRows(){return Math.ceil(this.config.vocabSize/4/Se)}async pick(e,n,i,s,r,o=!1,a=0,u=0,c=!1){let h=this.config,l=this.buffers,f=await this.head(e,n,!1),p=Math.ceil(h.vocabSize/ut),d=Math.min(i,Fs,p),m=A.fastPick>0,g=this.nativePicks(r,p),w=E=>({uOutW:{int:Se},uPenalty:s,uAllowedEnabled:{int:E&&this.allowedEnabled?1:0},uAllowedWidth:{int:this.allowedTokens?.width??1},uAllowedRows:{int:this.allowedRows},uAllowedStride:{int:this.allowedStride},uPresencePenalty:u,uLogitRows:{int:this.logitRows},uHeadSplit:{int:f.split},uHeadStride:{int:f.stride},...od(r),uPenaltyRow0:{int:a}}),v=(E,C)=>{let F=w(E);this.gpu.run({name:"pick",program:g?.max??this.gpu.program(m?ro:ac),inputs:{uLogits:f.logits,uMask:l.mask,uAllowed:this.allowedTokens??l.mask},uniforms:F,output:l.chunkMax,rect:{x:0,y:0,width:p,height:n}}),C&&this.gpu.run({name:"pick",program:g?.argmax??this.gpu.program(m?ei(ps,p):lc),inputs:{uMax:l.chunkMax,uLogits:f.logits,uMask:l.mask,uAllowed:this.allowedTokens??l.mask},uniforms:{...F,uChunks:{int:p},uRow:{int:n-1}},output:l.ids,rect:{x:0,y:0,width:1,height:1}}),this.gpu.run({name:"pick",program:this.gpu.program(m?ei(oo,p):oo),inputs:{uMax:l.chunkMax},uniforms:{uChunks:{int:p}},output:l.chunkRank,rect:{x:0,y:0,width:p,height:n}}),this.gpu.run({name:"pick",program:this.gpu.program(m?ei(ao,p):ao),inputs:{uRank:l.chunkRank},uniforms:{uChunks:{int:p}},output:l.chunkByRank,rect:{x:0,y:0,width:d,height:n}}),this.gpu.run({name:"pick",program:this.gpu.program(cc),inputs:{uLogits:f.logits,uMask:l.mask,uAllowed:this.allowedTokens??l.mask,uByRank:l.chunkByRank,uIds:l.ids},uniforms:{...F,uCount:{int:d}},output:l.candidates,rect:{x:0,y:0,width:ut/4+2,height:d*n}})},x=ut/4+2,k={x:0,y:0,width:x,height:d*n},y=c&&this.allowedEnabled,b;y&&(v(!1,!1),b=this.gpu.readStart(l.candidates,k));let S,$,T;try{v(!0,o),o||A.blockingReads<=0||y?(S=this.gpu.readStart(l.candidates,k),o&&await this.guessWhile(S),T=await b?.(),$=await S()):$=await this.gpu.readNow(l.candidates,k)}catch(E){throw b?.cancel(),S?.cancel(),E}this.guessedToken=o?Math.round($[(ut/4+1)*4]):-1;let O=E=>{let C=[];for(let F=0;F<n;F++){let R=new Int32Array(d*ut),N=new Float32Array(d*ut);for(let P=0;P<d;P++){let D=(F*d+P)*x,M=Math.round(E[(D+ut/4)*4]);for(let I=0;I<ut;I++)R[P*ut+I]=M*ut+I,N[P*ut+I]=E[D*4+I]}C.push({ids:R,logits:N})}return C},L=O($);if(!T)return L;let _=O(T);return L.map((E,C)=>({...E,unmasked:_[C]}))}async head(e,n=1,i=!0){if(this.lastRowOnly&&(e!==0||n!==1))throw new Error("The last batch kept only its last token's hidden state (row 0; see TUNING.lastRowOnly).");let s=this.buffers,r=this.embedding;return this.headScaled?r.rgba4?this.headRgba4(r,n,e,i):r.bits===4?this.headQ4Words(r,n,e,i):this.headQ6K(r,n,i,e):(this.normToH2(s.residual[0],this.finalNorm,s.lastNormed,n,e),r.rgba4?this.headRgba4(r,n,void 0,i):r.q6Split?this.headQ6Split(r,n,i):r.bits===6?this.headQ6K(r,n,i):this.q4WordsHead(r)?this.headQ4Words(r,n,void 0,i):(this.gpu.run({name:"head",program:this.gpu.program(ms({bits:r.bits,zeros:!!r.zeros,wrap:!0,precision:this.precision,bytes:r.bytes})),inputs:{uA:s.lastNormed,uW:r.quants,uS:r.scales,...r.zeros&&{uZ:r.zeros}},uniforms:{uKb:{int:r.blocks},uH:{int:r.rowsPerColumn},uRowTexels:{int:r.rowTexels},uG:{int:r.groups},uOutW:{int:Se},uLogitRows:{int:this.logitRows}},output:s.logits,rect:{x:0,y:0,width:Se,height:n*this.logitRows}}),{logits:s.logits,split:1,stride:0}))}scaledOf(e){let n=this.buffers;return e===n.residual[0]?n.scaled[0]:n.scaled[1]}headScratch=null;headTarget(e,n){let i=this.logitRows,s=e*n*i;return e===1?this.buffers.logits:((!this.headScratch||this.headScratch.height<s)&&(this.headScratch&&this.gpu.delete(this.headScratch),this.headScratch=this.f32(Se*4,Math.max(s,e*this.headRowsAtLoad*i))),this.headScratch)}headSlices(e,n,i,s){let r=this.buffers,o=this.logitRows;return n===1?{logits:r.logits,split:1,stride:0}:s?(this.gpu.run({name:"head",program:this.gpu.program(ec),inputs:{uP:e},uniforms:{uSplit:{int:n},uSliceRows:{int:o},uRows:{int:i}},output:r.logits,rect:{x:0,y:0,width:Se,height:i*o}}),{logits:r.logits,split:1,stride:0}):{logits:e,split:n,stride:i*o}}async headQ6K(e,n,i,s){let r=this.buffers,o=Math.max(1,Math.min((A.q6Expanded<0?this.headChoice?.split:void 0)??this.q6HeadSplit,4,e.blocks)),a=this.logitRows,u=this.headTarget(o,n),c=s!==void 0;if(c&&e.bytes)throw new Error("Only word-texel Q6_K heads read the scaled input.");let h=c&&this.sumsInOne(r.residual[0]),l="nativeProgram"in this.gpu?e.q6ExpandedWords?this.gpu.nativeProgram(this.nativeExpandedSpec(o>1,c)):!e.q6Expanded&&!e.bytes&&!e.quantPanels&&this.nativeHeadOn?this.gpu.nativeProgram(this.nativeHeadSpec(o>1,c,Math.ceil(e.blocks/o),!!e.q6Ordered)):null:null;if((e.q6Ordered||e.q6ExpandedWords)&&!l)throw new ae("Only the native heads read ordered Q6_K texels.");return await this.weightHead(e,{name:"head",program:l??this.gpu.program(hn(this.headWeightSource(e,e.q6Expanded?Jc({split:o>1,prescaled:c}):e.bytes?o>1?dc:pc:gc({split:o>1,prescaled:c})),h?1:this.parts)),inputs:{...c&&{uR:r.residual[0]},uA:c?r.scaled[0]:r.lastNormed,uW:e.quants,uS:e.scales},uniforms:{uKb:{int:e.blocks},uH:{int:e.rowsPerColumn},uRowTexels:{int:e.rowTexels},uG:{int:e.groups},uOutW:{int:Se},uLogitRows:{int:a},uKbSlice:{int:Math.ceil(e.blocks/o)},uRows:{int:n},...c&&{uRowA0:{int:s},uAOff:{int:this.config.hiddenSize/4+st},uROff:{int:this.config.hiddenSize/4},uParts:{int:h?1:this.parts},uTexels:{int:this.config.hiddenSize/4},uEps:this.config.normEps}},output:u,rect:{x:0,y:0,width:Se,height:o*n*a}},n,o),this.headSlices(u,o,n,i)}async headQ6Split(e,n,i){let s=Math.max(1,Math.min(A.q6HeadSplit,4,e.blocks)),r=this.logitRows,o=this.headTarget(s,n),a=Math.ceil(e.blocks/s),u=this.gpu.program(wc({split:s>1})),c=e.q6Split,h=c.colsPerPart*e.rowsPerColumn;for(let l=0;l<s*n;l++)for(let f=0;f<c.parts.length;f++){let p=c.parts[f],d=f*h,m=Math.min(e.groups,d+p.cols*e.rowsPerColumn);for(let g=d;g<m;){let w=g%Se,v=Math.min(Se-w,m-g),x=w===0&&v===Se?Math.floor((m-g)/Se):1;await this.gpu.runAsync({name:"head",work:a*8*48,program:u,inputs:{uA:this.buffers.lastNormed,uW:p.low,uHigh:p.high,uS:p.d,uSub:p.sub},uniforms:{uKb:{int:e.blocks},uH:{int:e.rowsPerColumn},uG:{int:e.groups},uOutW:{int:Se},uLogitRows:{int:r},uCol0:{int:f*c.colsPerPart},uKbSlice:{int:a},uRows:{int:n}},output:o,rect:{x:w,y:l*r+Math.floor(g/Se),width:v,height:x}}),g+=v*x}}return this.headSlices(o,s,n,i)}q4WordsHead(e){return e.bits===4&&!e.rgba4&&!e.bytes&&!e.quantPanels&&this.nativeHeadOn}async headQ4Words(e,n,i,s=!0){let r=this.buffers,o=Math.max(1,Math.min(A.nativeHeadSplit,4,e.blocks)),a=this.logitRows,u=this.headTarget(o,n),c=i!==void 0,h=Math.ceil(e.blocks/o),l=`q4 ${o>1} ${c} ${h} ${!!e.zeros}`,f=this.nativeHeads.get(l);f||this.nativeHeads.set(l,f=Nu({split:o>1,prescaled:c,kbSlice:h,zeros:!!e.zeros}));let p=c&&this.sumsInOne(r.residual[0]);return await this.weightHead(e,{name:"head",program:this.gpu.nativeProgram(f),inputs:{...c&&{uR:r.residual[0]},uA:c?r.scaled[0]:r.lastNormed,uW:e.quants,uS:e.scales,...e.zeros&&{uZ:e.zeros}},uniforms:{uKb:{int:e.blocks},uH:{int:e.rowsPerColumn},uRowTexels:{int:e.rowTexels},uG:{int:e.groups},uOutW:{int:Se},uLogitRows:{int:a},uKbSlice:{int:h},uRows:{int:n},...c&&{uRowA0:{int:i},uAOff:{int:this.config.hiddenSize/4+st},uROff:{int:this.config.hiddenSize/4},uParts:{int:p?1:this.parts},uTexels:{int:this.config.hiddenSize/4},uEps:this.config.normEps}},output:u,rect:{x:0,y:0,width:Se,height:o*n*a}},n,o),this.headSlices(u,o,n,s)}async headRgba4(e,n,i,s=!0){let r=this.buffers,o=Math.max(1,Math.min(A.headSplit,4,e.blocks)),a=this.logitRows,u=o*n*a,c=this.headTarget(o,n);return await this.gpu.runAsync({name:"head",work:Math.ceil(e.blocks/o)*24,program:this.gpu.program(hn(Sc({zeros:!!e.zeros,prescaled:i!==void 0}),i!==void 0&&this.sumsInOne(r.residual[0])?1:this.parts)),inputs:{...i!==void 0&&{uR:r.residual[0]},uA:i!==void 0?r.scaled[0]:r.lastNormed,uW:e.quants,uS:e.scales,...e.zeros&&{uZ:e.zeros}},uniforms:{uKb:{int:e.blocks},uH:{int:e.rowsPerColumn},uRowTexels:{int:e.rowTexels},uG:{int:e.groups},uOutW:{int:Se},uSliceRows:{int:a},uKbSlice:{int:Math.ceil(e.blocks/o)},uRows:{int:n},...i!==void 0&&{uRowA0:{int:i},uAOff:{int:this.config.hiddenSize/4+st},uROff:{int:this.config.hiddenSize/4},uParts:{int:this.parts},uTexels:{int:this.config.hiddenSize/4},uEps:this.config.normEps}},output:c,rect:{x:0,y:0,width:Se,height:u}}),this.headSlices(c,o,n,s)}async logits(e){let n=this.config,i=this.buffers;return await this.head(e),(await this.gpu.read(i.logits,{x:0,y:0,width:Se,height:this.logitRows})).subarray(0,n.vocabSize)}imageRuns(e,n){let i=[];for(let s of this.images){let r=Math.max(e,s.start),o=Math.min(e+n,s.start+s.height*s.width);r<o&&i.push({row:r-e,image:s,from:r-s.start,count:o-r})}return i}writeRopePositions(e,n){(!this.ropePositions||this.ropePositions.height<n)&&(this.ropePositions&&this.gpu.delete(this.ropePositions),this.ropePositions=this.gpu.texture(q.RGBA32F,1,this.capacity));let i=new Float32Array(4*n);for(let s=0;s<n;s++)i.set(this.ropeAt(e+s),4*s);return this.gpu.write(this.ropePositions,{x:0,y:0,width:1,height:n},{format:q.RGBA,type:q.FLOAT,pixels:i}),this.ropePositions}async forwardBatch(e,n,i=!1,s,r=!1){let o=this.config,a=this.buffers,u=e.length;a.residual=u<=he?a.residualSmall:a.residualLarge,this.gpu.setPhase(u<=he?"decode":"prompt"),u<=he&&this.gpu.decodeWork();let c=A.decodePaceLayers<0?this.gpu.decodeLayers:A.decodePaceLayers,h=this.position;this.gpu.hints=A.renderHints,this.gpu.cacheState=A.cacheState>0,this.gpu.coopThreads=Math.max(0,this.tuned.lanes??A.lanes),this.gpu.presentationFrames=A.presentationFrames,this.gpu.configurePacing(this.tuned.submissionReads??A.submissionReads,A.submissionMs),this.gpu.pollsBeforeSleep=A.fencePolls,this.gpu.promptSpinMs=A.promptFenceSpinMs,this.gpu.timedPolls=A.timedFencePolls>0,this.gpu.slowFencePromptFps=A.slowFencePromptFps,this.gpu.presentationFrames=A.presentationFrames,await this.reserve(u<=he&&A.qInCache>0?Math.min(this.contextLength,h+u*(1+this.querySlots())):h+u),i||this.gpu.write(a.ids,{x:0,y:0,width:1,height:u},{format:q.RED_INTEGER,type:q.UNSIGNED_INT,pixels:new Uint32Array(e)});let l=this.imageRuns(h,u);if(l.some(({image:$})=>!$.features))throw new Error("An image's rows are read again without its features.");this.batchRope=l.length&&this.imagePositions==="grid"?{positions:this.writeRopePositions(h,u)}:{pos0:this.ropeAt(h)[0]};let f=this.embedding,p=A.foldNorm===2&&this.mrt.scaled,d=p&&A.foldEach>0,m=$=>!!$&&($.rgba4||$.bits===4&&$.bytes||!!$.stored||d&&$.bits===8),g=u<=he&&A.foldNorm>0&&!n&&!o.streams,w=$=>m($.conv?.inProj??$.attention?.qkvg??$.linear?.inProj)&&(!$.linear||m($.linear.ba)),v=$=>{let T=this.layers[$];return g&&w(T)&&(d||m(T.gateUp))},x=$=>{let T=this.layers[$];return g&&m(T.gateUp)&&(d||w(T))},k=p&&f.rgba4&&v(0)&&!l.length;if(this.headScaled=p&&(f.rgba4||this.q4WordsHead(f)||f.bits===6&&!f.bytes&&!f.q6Split&&A.q6FoldNorm>0)&&x(this.layers.length-1),k){let $=o.hiddenSize/4,T={uIds:a.ids,uW:f.quants,uS:f.scales,...f.zeros&&{uZ:f.zeros},uNext:this.layers[0].operatorNorm},O={uKb:{int:f.blocks},uH:{int:f.rowsPerColumn},uRowTexels:{int:f.rowTexels},uTexels:{int:$},uChunk:{int:Math.ceil($/this.parts)}},L=[a.residual[0],a.scaled[0]],_=[["values",0,$],["rms",$,this.parts],["scaled",$+st,$/2]];for(let[E,C,F]of _)this.gpu.run({program:this.gpu.program(Yc({zeros:!!f.zeros,part:E})),inputs:T,uniforms:{...O,uBase:{int:C}},output:L,rect:{x:C,y:0,width:F,height:u}})}else f.q6Split?f.q6Split.parts.forEach(($,T)=>this.gpu.run({program:this.gpu.program(xc),inputs:{uIds:a.ids,uW:$.low,uHigh:$.high,uS:$.d,uSub:$.sub},uniforms:{uKb:{int:f.blocks},uH:{int:f.rowsPerColumn},uCol0:{int:T*f.q6Split.colsPerPart},uCols:{int:$.cols}},output:a.residual[0],rect:{x:0,y:0,width:o.hiddenSize/4,height:u}})):this.gpu.run({program:this.gpu.program(this.weightSource(f,f.bits===6?f.q6Expanded?f.q6ExpandedWords?Zc:el:f.bytes?kc:f.q6Ordered?yc:vc:Ac({bits:f.bits,zeros:!!f.zeros,bytes:f.bytes,rgba4:f.rgba4}))),inputs:{uIds:a.ids,...this.weightInputs(f),uS:f.scales,...f.zeros&&{uZ:f.zeros}},uniforms:{uKb:{int:f.blocks},uH:{int:f.rowsPerColumn},uRowTexels:{int:f.rowTexels}},output:a.residual[0],rect:{x:0,y:0,width:o.hiddenSize/4,height:u}});let y=async($,T,O,L,_=!1,E=0)=>{n&&(E&&(O=this.partials()),await n($,T,async()=>{let C=O;return _&&(this.gpu.run({program:this.gpu.program(E?this.fromSplit(Zr,["uX"],E):_==="pair"?this.readPair(Zr,"uX",O):Tn),uniforms:E?{}:this.pairIn(O),inputs:{uX:O,..._==="pair"&&!E&&this.quadInputs("uX",O)},output:this.debugTexture(),rect:{x:0,y:0,width:L/4,height:u}}),C=this.debugTexture()),{data:await this.gpu.read(C,{x:0,y:0,width:L/4,height:u}),rows:u,dims:L,offset:h}}))};for(let{row:$,image:T,from:O,count:L}of l)T.features&&this.gpu.write(a.residual[0],{x:0,y:$,width:o.hiddenSize/4,height:L},{format:q.RGBA,type:q.FLOAT,pixels:T.features.subarray(O*o.hiddenSize,(O+L)*o.hiddenSize)});await y(-1,"embedding",a.residual[0],o.hiddenSize);let b=u>he;if(o.streams)return this.lastRowOnly=!1,this.forwardStreams(e,h,n,b,c,s);let S=A.lastRowOnly>0&&u>he&&!n&&!r;this.lastRowOnly=S;for(let $=0;$<this.layers.length;$++){let T=this.layers[$],O=$>0&&c>0&&this.gpu.readsPerSlice>0&&$%c===0;b?await this.charge(0):(O&&await this.gpu.pace(2,!0,0,c),(!this.gpu.groupsDecode||c<=0||this.gpu.readsPerSlice<=0)&&A.flushLayers>0&&$>0&&$%A.flushLayers===0&&this.gpu.flush());let[L,_]=a.residual,E=v($),C=x($),F=E&&($>0||k&&p)?{a:L,norm:p?"prescaled":T.operatorNorm}:{a:a.normed};if(!F.norm){let X=[[T.conv?.inProj,a.bcx],[T.attention?.qkvg,a.qkvg],[T.linear?.inProj,a.lin?.inProj],[T.linear?.ba,a.lin?.ba]].filter(ie=>!!ie[0]&&!!ie[1]);F.a=this.normInput(L,T.operatorNorm,u,X,$>0,!n),await y($,"operator_norm",a.normed,o.hiddenSize,!0)}let R=0;if(T.linear){R=await this.linearAttend(T.linear,u,F,b,s,u<=he&&!n);let X=this.linDims();X&&a.lin&&(await y($,"lin_qkv",a.lin.qkv,X.C),await y($,"lin_o",a.lin.o,X.V),await y($,"lin_out",a.lin.out,X.V,!0))}else if(T.conv)R=await this.convolve(T.conv,u,F),await y($,"in_proj",a.bcx,3*o.hiddenSize,"pair"),await y($,"conv",a.convOut,o.hiddenSize,!0);else if(T.attention){if(R=await this.attend(T.attention,T.type,u,h,F,b,!n,G=>y($,"qkvg",a.qkvg,this.qkvgDims(),"pair",G)),this.prefixSaving&&T.attention.ring){let G=h+this.prefixSaving.row,H=this.gpu.texture(q.RGBA32UI,T.attention.kv.width,o.slidingWindow);this.prefixSaving.state.windows.push(H),this.copyPositions(T.attention.kv,T.attention.ring,H,o.slidingWindow,Math.max(0,G-o.slidingWindow),G)}await y($,"q",a.q,o.numHeads*o.headDim),await y($,"attn_out",a.attnOut,o.numHeads*o.headDim,!0);let X=o.numKvHeads*o.headDim,ie=h+u,se=T.attention.kv;n&&!T.attention.ring&&ie<=2**this.kvShift&&await n($,"kv",async()=>{let G=2*X/4;return(this.kvDebug?.width!==G||this.kvDebug.height<ie)&&(this.kvDebug&&this.gpu.delete(this.kvDebug),this.kvDebug=this.f32(2*X,Math.max(ie,this.capacity))),this.gpu.run({program:this.gpu.program(Tn),inputs:{uX:se},output:this.kvDebug,rect:{x:0,y:0,width:G,height:ie}}),{data:await this.gpu.read(this.kvDebug,{x:0,y:0,width:G,height:ie}),rows:ie,dims:2*X,offset:0}})}await y($,"op_out",a.opOut,o.hiddenSize,"pair",R),this.addNormed(L,R?this.partials():a.opOut,T.postOperatorNorm,_,u,R,C&&p?T.ffnNorm:void 0),await y($,"after_op",_,o.hiddenSize);let N=S&&$===this.layers.length-1,P=N?1:u,D=N?L:_,M=N?_:L;N&&this.copyRow(_,u-1,L);let I=C?a.normed:this.normInput(D,T.ffnNorm,P,[[T.gateUp,a.gateUp]],!0,!n),B=a.act;if(P<=he){let X=C?this.splitPartials(_,T.gateUp,u,p?"prescaled":T.ffnNorm):this.splitPartials(I,T.gateUp,P);this.gpu.run({name:"swiglu",program:this.gpu.program(Mi(Jr,X)),inputs:{uP:this.partials()},uniforms:{uSplitIn:{int:X},uHalf:{int:o.intermediateSize/4}},output:a.act,rect:{x:0,y:0,width:o.intermediateSize/8,height:P}})}else{await this.matmul(I,T.gateUp,a.gateUp,u),B=this.floatInput(P,[[T.down,a.ffnOut]],!n)??a.act;let X=B.internal===q.RGBA16F;this.gpu.run({name:"swiglu",program:this.gpu.program(this.readPair(X?ic:io,"uGU",a.gateUp)),inputs:{uGU:a.gateUp,...this.quadInputs("uGU",a.gateUp)},uniforms:{uHalf:{int:o.intermediateSize/4},...this.pairIn(a.gateUp)},output:B,rect:{x:0,y:0,width:o.intermediateSize/(X?4:8),height:u}})}let K=await this.project(B,T.down,a.ffnOut,P);await y($,"ffn_out",a.ffnOut,o.hiddenSize,"pair",K),this.addNormed(D,K?this.partials():a.ffnOut,T.postFfnNorm,M,P,K,p?$+1<this.layers.length?v($+1)?this.layers[$+1].operatorNorm:void 0:this.headScaled?this.finalNorm:void 0:void 0),N&&this.copyRow(_,0,L),await y($,"l_out",L,o.hiddenSize),b&&(this.unpaced+=u*this.layerWork($))}return this.position+=u,S?0:u-1}unpaced=0;work=null;layerWork(e){return this.work??=this.layers.map(n=>[n.conv?.inProj,n.conv?.outProj,n.attention?.qkvg,n.attention?.o,n.linear?.inProj,n.linear?.ba,n.linear?.outProj,n.gateUp,n.down].filter(i=>!!i).reduce((i,s)=>i+s.N*s.K,0)),this.work[e]}async charge(e){if(this.unpaced+=e,A.paceLayers<=0)return;let n=this.layers.reduce((i,s,r)=>i+this.layerWork(r),0)/this.layers.length;this.unpaced<A.paceLayers*this.batchSize*n||(this.unpaced=0,await this.gpu.pace(A.paceAhead))}};var Me={FLOAT:1,UINT8:2,INT8:3,UINT16:4,INT16:5,INT32:6,INT64:7,STRING:8,BOOL:9,FLOAT16:10,DOUBLE:11,UINT32:12,UINT64:13,BFLOAT16:16,UINT4:21,INT4:22},u2=new TextDecoder,Pl=class t{buf;end;pos;constructor(e,n=0,i=e.length){this.buf=e,this.end=i,this.pos=n}done(){return this.pos>=this.end}varint(){let e=this.buf,n=0,i;for(let r=0;r<28;r+=7)if(i=e[this.pos++],n|=(i&127)<<r,i<128)return n>>>0;i=e[this.pos++],n|=(i&15)<<28;let s=(i&127)>>4;if(i>=128)for(let r=3;r<32&&(i=e[this.pos++],s|=(i&127)<<r,!(i<128));r+=7);return(s|0)*2**32+(n>>>0)}tag(){if(this.pos>=this.end)return null;let e=this.varint();return[Math.floor(e/8),e&7]}sub(){let e=this.varint(),n=this.pos;if(this.pos+=e,this.pos>this.end)throw new Error("ONNX: truncated message");return new t(this.buf,n,n+e)}bytes(){let e=this.varint(),n=this.pos;if(this.pos+=e,this.pos>this.end)throw new Error("ONNX: truncated message");return this.buf.subarray(n,n+e)}string(){return u2.decode(this.bytes())}float(){let e=this.buf,n=this.pos;return this.pos+=4,new DataView(e.buffer,e.byteOffset+n,4).getFloat32(0,!0)}skip(e){switch(e){case 0:this.varint();break;case 1:this.pos+=8;break;case 2:{let n=this.varint();this.pos+=n;break}case 5:this.pos+=4;break;default:throw new Error(`ONNX: unsupported wire type ${e}`)}}varints(e,n){if(e===2){let i=this.sub();for(;!i.done();)n.push(i.varint())}else n.push(this.varint())}floats(e,n){if(e===2){let i=this.sub();for(;!i.done();)n.push(i.float())}else n.push(this.float())}};function gd(t){let e={name:"",dims:[],dataType:0},n;for(let i=t.tag();i;i=t.tag()){let[s,r]=i;if(s===1)t.varints(r,e.dims);else if(s===2)e.dataType=t.varint();else if(s===8)e.name=t.string();else if(s===9)e.raw=t.bytes();else if(s===4)t.floats(r,e.floatData??=[]);else if(s===7)t.varints(r,e.int64Data??=[]);else if(s===13){let o=t.sub(),a="",u="";for(let c=o.tag();c;c=o.tag())c[0]===1?a=o.string():c[0]===2?u=o.string():o.skip(c[1]);(n??={})[a]=u}else t.skip(r)}return n&&(e.external={location:n.location??"",offset:Number(n.offset??0),length:Number(n.length??Number.NaN)}),e}function c2(t){let e={name:"",type:0};for(let n=t.tag();n;n=t.tag()){let[i,s]=n;i===1?e.name=t.string():i===20?e.type=t.varint():i===2?e.f=t.float():i===3?e.i=t.varint():i===4?e.s=t.string():i===5?e.t=gd(t.sub()):i===7?t.floats(s,e.floats??=[]):i===8?t.varints(s,e.ints??=[]):i===9?(e.strings??=[]).push(t.string()):t.skip(s)}return e}function l2(t){let e={name:"",opType:"",domain:"",inputs:[],outputs:[],attributes:new Map};for(let n=t.tag();n;n=t.tag()){let[i,s]=n;if(i===1)e.inputs.push(t.string());else if(i===2)e.outputs.push(t.string());else if(i===3)e.name=t.string();else if(i===4)e.opType=t.string();else if(i===7)e.domain=t.string();else if(i===5){let r=c2(t.sub());e.attributes.set(r.name,r)}else t.skip(s)}return e}function md(t){let e="";for(let n=t.tag();n;n=t.tag())n[0]===1?e=t.string():t.skip(n[1]);return e}function ii(t){let e=new Pl(t);for(let n=e.tag();n;n=e.tag()){if(n[0]!==7||n[1]!==2){e.skip(n[1]);continue}let i=e.sub(),s={name:"",nodes:[],initializers:new Map,inputs:[],outputs:[]};for(let r=i.tag();r;r=i.tag()){let[o,a]=r;if(o===1)s.nodes.push(l2(i.sub()));else if(o===2)s.name=i.string();else if(o===5){let u=gd(i.sub());s.initializers.set(u.name,u)}else o===11?s.inputs.push(md(i.sub())):o===12?s.outputs.push(md(i.sub())):i.skip(a)}return s}throw new Error("ONNX: no graph in the model")}function Rs(t){switch(t){case 1:case 6:case 12:return 4;case 2:case 3:case 9:return 1;case 4:case 5:case 10:case 16:return 2;case 7:case 11:case 13:return 8;case 21:case 22:return .5;default:return Number.NaN}}function wd(t){if(t.int64Data)return t.int64Data;if(t.dataType!==Me.INT64||!t.raw)throw new Error(`ONNX: ${t.name} has no inline int64 data`);let e=t.raw,n=new DataView(e.buffer,e.byteOffset,e.byteLength),i=[];for(let s=0;s+8<=e.length;s+=8)i.push(Number(n.getBigInt64(s,!0)));return i}var h2={size:0,read:async()=>new Uint8Array(0)};async function*yd(t){let{data:e}=t,n=t.graph instanceof Uint8Array?t.graph:await t.graph.read(0,t.graph.size),i=new Et(t.readAhead?.reads,t.readAhead?.bytes,t.releaseReadBuffers===!0),{config:s,layers:r,finalNorm:o,emb:a,chunkRows:u}=bd(n,t.config,t.embeddingChunkRows??2048,y=>i.add({...y,source:typeof e!="function"?e:y.bytes?h2:e(y.location)}));yield{kind:"config",config:s};let{hiddenSize:c,intermediateSize:h,numHeads:l,numKvHeads:f,headDim:p,numLayers:d}=s,m=async(y,b)=>{let S=await i.take(y.name);if(y.dataType===Me.FLOAT16){let $=Ot(S);if(i.release(S),$.length!==b)throw new Error(`ONNX: ${y.name} has ${$.length} values, expected ${b}`);return $}if(y.dataType===Me.FLOAT){let $=new Float32Array(S.slice().buffer);if(i.release(S),$.length!==b)throw new Error(`ONNX: ${y.name} has ${$.length} values, expected ${b}`);return $}throw new Error(`ONNX: ${y.name} has data type ${y.dataType}, expected float16 or float`)},g=new Map,w=async(y,b)=>{let S=y[0].w.K,$=0;for(let{w:R,segments:N}of y){if(R.K!==S)throw new Error(`ONNX: ${R.name} has K ${R.K}, expected ${S}`);for(let P of N){if(P.start+P.rows>R.N)throw new Error(`ONNX: rows ${P.start}..${P.start+P.rows} are outside ${R.name}`);$+=P.rows}}if($%4!==0)throw new Error(`ONNX: ${$} rows isn't a multiple of 4`);let T=S/32;if(y.some(R=>R.w.bits===8)){let R=Bt($,S,8,!1),N=new Float32Array(S);for(let{w:P,segments:D}of y){let M=await i.take(P.quant.name),I=await i.take(P.scales.name),B=xd(P.scales,I),K=P.zp?await i.take(P.zp.name):null;for(let{start:X,rows:ie,to:se,perm:G}of D)for(let H=0;H<ie;H++)vd(P.bits,S,M,B,K,X+(G?G[H]:H),N),Vt(R,se+H,N,1);for(let X of[M,I,K])X&&i.release(X)}return R}let O=Math.ceil(T/2),L=y.some(R=>R.w.zp),_=`${b}:${$}x${S}:${L}`,E=t.reusePieces?g.get(_):void 0;E||(E={scales:new Uint16Array($*T),zeros:L?new Uint8Array($*T):null,raw:new Uint8Array($*T*16)},t.reusePieces&&g.set(_,E)),E.zeros?.fill(8);let C={N:$,K:S,bits:4,quants:new Uint32Array(0),...E},F=C.raw;for(let{w:R,segments:N}of y){let P=await i.take(R.quant.name),D=await i.take(R.scales.name),M=xd(R.scales,D),I=R.zp?await i.take(R.zp.name):null,B=T*16;for(let{start:K,rows:X,to:ie,perm:se}of N){let G=se?Array.from(se.subarray(0,X),(H,J)=>({from:K+H,at:ie+J,count:1})):[{from:K,at:ie,count:X}];for(let{from:H,at:J,count:te}of G)F.set(P.subarray(H*B,(H+te)*B),J*B),El(C,J,M.subarray(H*T*2),I?I.subarray(H*O):null,te)}for(let K of[P,D,I])K&&i.release(K)}return C},v=(y,b=0)=>({w:y,segments:[{start:0,rows:y.N,to:b}]});for(let y=0;y<d;y++){let b=r[y],[S,$,T,O]=b.norms,L=await m(S,c),_=$?await m($,c):void 0,E=await m(T,c),C=O?await m(O,c):void 0,F,R,N,P=!1;if(b.type==="linear_attention"){let ie=s.linear;if(!ie)throw new Error("ONNX: the config has no Gated DeltaNet shapes");let[se,G,H,J,te]=b.matrices,Y=ie.numValueHeads,V=await w([v(se),v(G,se.N)],"inProj"),W=await w([v(H),v(J,Y)],"ba"),Q=await w([v(te)],"outProj"),[oe,ve,ue,ye]=b.extra;N={inProj:V,ba:W,outProj:Q,conv:await m(oe,se.N*ie.convKernel),a:await m(ve,Y),dtBias:await m(ue,Y),norm:await m(ye,ie.valueHeadDim)}}else if(b.type==="conv"){let[ie,se]=b.matrices,G=b.bcx??[],H=await w([{w:ie,segments:G.map((Y,V)=>({...Y,to:V*c}))}],"inProj"),J=await w([v(se)],"outProj"),te=await m(b.extra[0],c*s.convKernel);F={inProj:H,outProj:J,kernel:te}}else{let[ie,se,G]=b.matrices,H=b.matrices[b.gateWeight?4:3],J=l*p,te=f*p,Y=J+2*te,V=s.gatePerDim?Array.from({length:l},(Re,Ge)=>[{start:2*Ge*p,rows:p,to:Ge*p},{start:(2*Ge+1)*p,rows:p,to:Y+Ge*p}]).flat():null,W=b.hfHeads&&Cs(b.type,s)<p;P=!!W;let Q=W?Mn(l,p,Cs(b.type,s)):void 0,oe=W?Mn(f,p,Cs(b.type,s)):void 0,ve=W?Mn(1,p,Cs(b.type,s)):void 0;b.hfHeads&&f2(await i.take(`rope@${y}`),b.hfHeads,Cs(b.type,s),y);let ue=await w([{w:ie,segments:V??[{...b.q,to:0,...Q&&{perm:Q}},...b.gate?[{...b.gate,to:Y}]:[]]},{w:se,segments:[{start:0,rows:se.N,to:J,...oe&&{perm:oe}}]},v(G,J+te),...b.gateWeight?[v(b.gateWeight,Y)]:[]],"qkvg"),ye=await w([v(H)],"o"),be=Re=>ve?Float32Array.from(ve,Ge=>Re[Ge]):Re,me=be(await m(b.extra[0],p)),ce=be(await m(b.extra[1],p));R={qkvg:ue,o:ye,qNorm:me,kNorm:ce}}let[D,M,I]=b.matrices.slice(-3),B=await w([v(D),v(M,h)],"gateUp"),K=await w([v(I)],"down"),X={type:b.type,operatorNorm:L,ffnNorm:E,gateUp:B,down:K};_&&(X.postOperatorNorm=_),C&&(X.postFfnNorm=C),F&&(X.conv=F),R&&(X.attention=R),N&&(X.linear=N),yield{kind:"layer",layer:y,value:X,...P&&{headsReordered:P}}}yield{kind:"finalNorm",value:await m(o,c)};let x,k;if(t.releaseReadBuffers)for(let y of g.values())for(let b of[y.raw,y.scales,y.zeros])b?.buffer?.transfer?.(0);g.clear();for(let y=0;y<a.N;y+=u){let b=Math.min(u,a.N-y);if(a.kind==="float"){let _=await i.take(`floats@${y}`),E=Bt(b,c,8,!1);p2(E,_,a.weight.dataType,b),i.release(_),yield{kind:"embedding",value:E,row0:y,totalRows:a.N};continue}let S=await i.take(`quant@${y}`),$=await i.take(`scales@${y}`),T=a.zp?await i.take(`zp@${y}`):null;if(a.kind==="q8"){let _=Bt(b,c,8,!1),E=new Float32Array(c);for(let C=0;C<b;C++)vd(8,c,S,$,T,C,E),Vt(_,C,E,1);for(let C of[S,$,T])C&&i.release(C);yield{kind:"embedding",value:_,row0:y,totalRows:a.N};continue}let O=c/32;if(S.length<b*O*16)throw new Error("MatMulNBits data is too short");t.reusePieces||(x=k=void 0),x??=new Uint16Array(u*O),T&&(k??=new Uint8Array(u*O));let L={N:b,K:c,bits:4,quants:new Uint32Array(0),scales:x.subarray(0,b*O),zeros:T&&k?k.subarray(0,b*O).fill(8):null,raw:t.reusePieces?S.subarray(0,b*O*16):S.slice(0,b*O*16)};El(L,0,$,T,b),yield{kind:"embedding",value:L,row0:y,totalRows:a.N};for(let _ of[S,$,T])_&&i.release(_)}}function xd(t,e){if(t.dataType===Me.FLOAT16)return e;if(t.dataType!==Me.FLOAT)throw new Error(`ONNX: ${t.name} has data type ${t.dataType}, expected float16 or float`);let n=new DataView(e.buffer,e.byteOffset,e.byteLength),i=new Uint8Array(e.length/2);for(let s=0;s<e.length/4;s++){let r=fn(n.getFloat32(s*4,!0));i[2*s]=r&255,i[2*s+1]=r>>8}return i}function vd(t,e,n,i,s,r,o){let a=e/32,u=Qe(),c=t===4?Math.ceil(a/2):a;for(let h=0;h<a;h++){let l=(r*a+h)*2,f=u[i[l]|i[l+1]<<8],p=h*32;if(t===8){let d=s?s[r*c+h]:128,m=(r*a+h)*32;for(let g=0;g<32;g++)o[p+g]=f*(n[m+g]-d)}else{let d=s?s[r*c+(h>>1)]>>((h&1)<<2)&15:8,m=(r*a+h)*16;for(let g=0;g<16;g++){let w=n[m+g];o[p+2*g]=f*((w&15)-d),o[p+2*g+1]=f*((w>>4)-d)}}}}var Cs=(t,e)=>t==="full_attention"?e.ropeDimsFull:e.ropeDimsSliding;function f2(t,e,n,i){let s=e.dataType===Me.FLOAT16?Ot(t):new Float32Array(t.slice().buffer);for(let r=0;r<s.length;r++)if(!(r<n/2?s[r]>0:s[r]===0))throw new Error(`ONNX: layer ${i}'s rotary cache doesn't rotate its first ${n} dims per head`)}function p2(t,e,n,i){let s=t.K,r=Rs(n);if(n!==Me.FLOAT16&&n!==Me.FLOAT)throw new Error(`ONNX: embedding data type ${n}, expected float16 or float`);if(e.length<i*s*r)throw new Error(`ONNX: ${e.length} embedding bytes for ${i} rows of ${s}`);let o=new Float32Array(s),a=Qe(),u=new DataView(e.buffer,e.byteOffset,e.byteLength);for(let c=0;c<i;c++){let h=c*s*r;if(r===2)for(let l=0;l<s;l++,h+=2)o[l]=a[e[h]|e[h+1]<<8];else for(let l=0;l<s;l++,h+=4)o[l]=u.getFloat32(h,!0);Vt(t,c,o,1)}}function bd(t,e,n,i){let s=t instanceof Uint8Array?ii(t):t,r=new Ps(s),o=g2(e,r),a=o.hiddenSize,u=o.intermediateSize,c=o.numKvHeads*o.headDim,h=o.layerTypes.map((w,v)=>r.layerPlan(v,w,o));h.forEach((w,v)=>{if(w.type!=="conv"&&w.type!=="linear_attention"){let[,b,S]=w.matrices;if(b.N!==c||S.N!==c)throw new Error(`ONNX: layer ${v} k/v projections have ${b.N}/${S.N} rows`)}let[x,k,y]=w.matrices.slice(-3);if(x.N!==u||k.N!==u||y.K!==u)throw new Error(`ONNX: layer ${v} MLP shapes don't match`)});let l=w=>{if(!w)return;let v=qi(w);if(w.raw){if(w.raw.length!==v)throw new Error(`ONNX: ${w.name} has ${w.raw.length} bytes, expected ${v}`);i({key:w.name,location:"",offset:0,length:v,bytes:w.raw});return}if(!w.external)throw new Error(`ONNX: ${w.name} has no data`);if(w.external.length!==v)throw new Error(`ONNX: ${w.name} has ${w.external.length} bytes, expected ${v}`);i({key:w.name,location:w.external.location,offset:w.external.offset,length:v})},f=w=>{l(w.quant),l(w.scales),l(w.zp)};for(let[w,v]of h.entries()){for(let x of v.norms)l(x);if(v.hfHeads){let x=v.hfHeads,k=x.dims[1]*Rs(x.dataType);if(!x.external||x.external.length!==qi(x))throw new Error(`ONNX: ${x.name} is expected in the external data file`);i({key:`rope@${w}`,location:x.external.location,offset:x.external.offset+k,length:k})}for(let x of v.matrices.slice(0,-3))f(x);for(let x of v.extra)l(x);for(let x of v.matrices.slice(-3))f(x)}let p=r.finalNorm();l(p);let d=r.embedding(a);if(d.N%4!==0)throw new Error(`ONNX: the embedding has ${d.N} rows, not a multiple of 4`);if(n<d.N&&n%4!==0)throw new Error(`ONNX: embedding chunks of ${n} rows aren't a multiple of 4`);let m=a/32,g=Math.ceil(m/2);for(let w=0;w<d.N;w+=n){let v=Math.min(n,d.N-w),x=(k,y,b)=>{if(!k.external)throw new Error(`ONNX: ${k.name} is expected in the external data file`);if(k.external.length!==qi(k)||y*d.N!==qi(k))throw new Error(`ONNX: ${k.name} has ${k.external.length} bytes, expected ${y*d.N}`);i({key:`${b}@${w}`,location:k.external.location,offset:k.external.offset+w*y,length:v*y})};if(d.kind==="float"){x(d.weight,a*Rs(d.weight.dataType),"floats");continue}x(d.quant,m*(d.kind==="q8"?32:16),"quant"),x(d.scales,m*2,"scales"),d.zp&&x(d.zp,d.kind==="q8"?m:g,"zp")}return{config:o,layers:h,finalNorm:p,emb:d,chunkRows:n}}function kd(t,e){return d2(ii(t),e)}function d2(t,e){let n=new Set;return bd(t,e,Number.MAX_SAFE_INTEGER,i=>{i.bytes||n.add(i.location)}),{dataFiles:[...n]}}function qi(t){let e=1;for(let n of t.dims)e*=n;return Math.ceil(e*Rs(t.dataType))}var Ps=class{graph;consumers=new Map;producers=new Map;constructor(e){this.graph=e;for(let n of e.nodes){for(let i of n.inputs){let s=this.consumers.get(i);s?s.push(n):this.consumers.set(i,[n])}for(let i of n.outputs)this.producers.set(i,n)}}init(e){let n=this.graph.initializers.get(e);if(!n)throw new Error(`ONNX: missing initializer ${e}`);return n}has(e){return this.graph.initializers.has(e)}constant(e){let n=this.graph.initializers.get(e);if(n)return n;let i=this.producerOf(e),s=i?.opType==="Constant"?i.attributes.get("value")?.t:void 0;if(!s)throw new Error(`ONNX: ${e} is not a constant`);return s}consumersOf(e){return this.consumers.get(e)??[]}producerOf(e){return this.producers.get(e)}nbitsNode(e){let n=r=>r.toLowerCase().replace(/[^a-z0-9]+/g,"_"),i=n(e).replace(/^_/,""),s=this.graph.nodes.filter(r=>r.opType==="MatMulNBits"&&(r.name.startsWith(e)||this.has(r.inputs[1])&&n(r.inputs[1]).startsWith(i)));if(s.length>1)throw new Error(`ONNX: ${s.length} MatMulNBits nodes under ${e}`);return s[0]}hasNBits(e){return this.nbitsNode(e)!==void 0}wideNBits(e){let n=this.nbitsNode(e);if(!n)throw new Error(`ONNX: no MatMulNBits node under ${e}`);let i=this.init(n.inputs[1]),s=this.init(n.inputs[2]),r=n.inputs[3]?this.init(n.inputs[3]):null,o=f=>n.attributes.get(f)?.i,a=o("N"),u=o("K"),c=o("bits"),h=o("block_size");if(a===void 0||u===void 0||h===void 0||c!==4&&c!==8||h%32||c===4&&h!==32)throw new Error(`ONNX: ${n.name} is not 4-bit in blocks of 32 or 8-bit in blocks of a multiple of 32`);if(n.inputs[4]||n.inputs[5])throw new Error(`ONNX: ${n.name} has g_idx or bias inputs`);let l=Math.ceil(u/h);if(Xt(i,Me.UINT8,a*l*(h*c/8)),s.dataType!==Me.FLOAT16&&s.dataType!==Me.FLOAT)throw new Error(`ONNX: ${s.name} has data type ${s.dataType}, expected float16 or float`);return Xt(s,s.dataType,a*l),r&&Xt(r,Me.UINT8,a*(c===4?Math.ceil(l/2):l)),{name:e,node:n,N:a,K:u,bits:c,blockSize:h,quant:i,scales:s,zp:r}}nbits(e){let n=this.wideNBits(e);if(n.blockSize!==32)throw new Error(`ONNX: ${n.node.name} is not in blocks of 32`);return n}layerPlan(e,n,i){if(i.linear)return this.qwenLayerPlan(e,n,i);let s=i.hiddenSize,r=`model.layers.${e}.`,o=y=>this.init(`${r}${y}.weight`),a=y=>this.has(`${r}${y}.weight`)?o(y):null,u=[o("operator_layernorm"),a("post_operator_layernorm"),o("ffn_layernorm"),a("post_ffn_layernorm")],c=y=>this.nbits(`/model/layers.${e}/${y}/`),h=[c("mlp/gate_proj"),c("mlp/up_proj"),c("mlp/down_proj")];if(n==="conv"){let y=c("conv/in_proj"),b=c("conv/out_proj");if(y.N!==3*s||y.K!==s||b.N!==s||b.K!==s)throw new Error(`ONNX: layer ${e} conv projections have unexpected shapes`);let S=this.init(`${r}conv.conv.weight`);if(Xt(S,S.dataType,s*i.convKernel),S.dims[0]!==s||S.dims[S.dims.length-1]!==i.convKernel)throw new Error(`ONNX: ${S.name} is [${S.dims}]`);return{type:n,norms:u,matrices:[y,b,...h],extra:[S],bcx:this.bcxSegments(y,s),q:{start:0,rows:0}}}let l=c("attn/q_proj"),f=c("attn/k_proj"),p=c("attn/v_proj"),d=c("attn/o_proj"),m=i.numHeads*i.headDim,g=[this.init(`${r}attn.q_norm.layernorm.weight`),this.init(`${r}attn.k_norm.layernorm.weight`)],w=this.checkRotary(e,n,i),v=w?{hfHeads:w}:{};if(l.N===m&&!i.attentionGate)return{type:n,norms:u,matrices:[l,f,p,d,...h],extra:g,q:{start:0,rows:m},...v};if(l.N===m){let y=c("attn/gate_proj");return{type:n,norms:u,matrices:[l,f,p,y,d,...h],extra:g,q:{start:0,rows:m},gateWeight:y,...v}}let{q:x,gate:k}=this.qGateSegments(l,i);return{type:n,norms:u,matrices:[l,f,p,d,...h],extra:g,q:x,gate:k,...v}}qwenLayerPlan(e,n,i){let s=i.hiddenSize,r=`model.layers.${e}.`,o=[this.init(`${r}input_layernorm.weight`),null,this.init(`${r}post_attention_layernorm.weight`),null],a=f=>this.nbits(`/model/layers.${e}/${f}/`),u=[a("mlp/gate_proj"),a("mlp/up_proj"),a("mlp/down_proj")],c=i.linear;if(!c)throw new Error("ONNX: the config has no Gated DeltaNet shapes");if(n==="linear_attention"){let f=c.numKeyHeads*c.keyHeadDim,p=c.numValueHeads*c.valueHeadDim,d=a("gdn/in_proj_qkv"),m=a("gdn/in_proj_z"),g=a("gdn/in_proj_b"),w=a("gdn/in_proj_a"),v=a("gdn/out_proj"),x=c.numValueHeads;if(d.N!==2*f+p||m.N!==p||g.N!==x||w.N!==x||v.N!==s||v.K!==p)throw new Error(`ONNX: layer ${e} Gated DeltaNet shapes don't match`);let k=this.init(`${r}gdn.conv1d.weight`);if(k.dims[0]!==d.N||k.dims[k.dims.length-1]!==c.convKernel)throw new Error(`ONNX: ${k.name} is [${k.dims}]`);return{type:n,norms:o,matrices:[d,m,g,w,v,...u],extra:[k,this.init(`${r}gdn.A_neg_exp`),this.init(`${r}gdn.dt_bias`),this.init(`${r}gdn.norm.weight`)],q:{start:0,rows:0}}}let h=a("attn/q_proj");if(h.N!==2*i.numHeads*i.headDim)throw new Error(`ONNX: layer ${e} q_proj has ${h.N} rows, expected q and gate`);let l=this.graph.nodes.find(f=>f.opType==="RotaryEmbedding"&&f.name.startsWith(`/model/layers.${e}/`));if(!l||l.attributes.get("rotary_embedding_dim")?.i!==i.ropeDimsFull||(l.attributes.get("interleaved")?.i??0)!==0)throw new Error(`ONNX: layer ${e} doesn't rotate the first ${i.ropeDimsFull} dims, non-interleaved`);return{type:n,norms:o,matrices:[h,a("attn/k_proj"),a("attn/v_proj"),a("attn/o_proj"),...u],extra:[this.init(`${r}attn.q_norm.layernorm.weight`),this.init(`${r}attn.k_norm.layernorm.weight`)],q:{start:0,rows:i.numHeads*i.headDim}}}outputOf(e){return e.node.outputs[0]}splitSizes(e){let n=e.attributes.get("axis")?.i??0;if(n!==-1&&n!==2&&n!==1)throw new Error(`ONNX: ${e.name} doesn't split the channels axis`);let i=e.inputs[1];if(i)return wd(this.constant(i));let s=e.attributes.get("split")?.ints;if(s)return s;throw new Error(`ONNX: ${e.name} has no split sizes`)}qGateSegments(e,n){let i=this.consumersOf(this.outputOf(e)).find(h=>h.opType==="Split");if(!i)throw new Error(`ONNX: ${e.name} (${e.N} rows) is not split into q and gate`);let s=this.splitSizes(i),r=n.numHeads*n.headDim;if(s.length!==2||s[0]+s[1]!==e.N)throw new Error(`ONNX: ${i.name} sizes [${s}]`);let o=i.outputs.findIndex(h=>this.consumersOf(h).some(l=>l.opType==="Sigmoid"));if(o<0)throw new Error(`ONNX: no Sigmoid reads ${i.name}`);let a=[0,s[0]],u={start:a[o],rows:s[o]},c={start:a[1-o],rows:s[1-o]};if(c.rows!==r||u.rows!==n.numHeads)throw new Error(`ONNX: ${i.name} parts are ${c.rows} q rows and ${u.rows} gate rows`);return{q:c,gate:u}}bcxSegments(e,n){let i=this.outputOf(e),s=this.consumersOf(i).find(l=>l.opType==="Transpose"),r=[i,...s?s.outputs:[]].flatMap(l=>this.consumersOf(l)).find(l=>l.opType==="Split");if(!r)throw new Error(`ONNX: ${e.name} is not split into B, C, x`);let o=this.splitSizes(r);if(o.length!==3||o.some(l=>l!==n))throw new Error(`ONNX: ${r.name} sizes [${o}]`);let a=this.graph.nodes.find(l=>(l.opType.startsWith("CausalConv")||l.opType==="Conv")&&r.outputs.some(f=>this.feeds(f,l)));if(!a)throw new Error(`ONNX: no convolution after ${r.name}`);let u=new Set([a.outputs[0]]);for(let l of this.consumersOf(a.outputs[0]))l.opType==="Slice"&&u.add(l.outputs[0]);let c=r.outputs.findIndex(l=>this.consumersOf(l).some(f=>f.opType==="Mul"&&f.inputs.some(p=>u.has(p))));if(c<0)throw new Error(`ONNX: can't find C after ${a.name}`);let h=[0,1,2].filter(l=>l!==c);return[h[0],c,h[1]].map(l=>({start:l*n,rows:n}))}feeds(e,n){return n.inputs.includes(e)?!0:this.consumersOf(e).some(i=>i.opType==="Mul"&&i.outputs.some(s=>n.inputs.includes(s)||this.consumersOf(s).some(r=>r.opType==="Concat"&&r.outputs.some(o=>n.inputs.includes(o)))))}checkRotary(e,n,i){let s=`/model/layers.${e}/`,r=this.graph.nodes.find(h=>h.opType==="GroupQueryAttention"&&h.name.startsWith(s));if(!r)throw new Error(`ONNX: no GroupQueryAttention in layer ${e}`);let o=n==="full_attention"?i.ropeDimsFull:i.ropeDimsSliding;if(r.attributes.get("do_rotary")?.i!==1){let h=this.graph.nodes.filter(p=>p.opType==="RotaryEmbedding"&&p.name.startsWith(`${s}attn/`)),l=h[0]?.inputs[3],f=l?this.graph.initializers.get(l):void 0;if(h.length!==2||!f||h.some(p=>p.inputs[3]!==l||(p.attributes.get("interleaved")?.i??0)!==0||(p.attributes.get("rotary_embedding_dim")?.i??0)!==0)||f.dims.length!==2||f.dims[1]*2!==i.headDim||!r.inputs.slice(0,2).every(p=>h.some(d=>d.outputs[0]===p)))throw new Error(`ONNX: layer ${e}'s attention doesn't rotate q and k over each head, non-interleaved`);return f}if((r.attributes.get("rotary_interleaved")?.i??0)!==0)throw new Error(`ONNX: ${r.name} doesn't apply non-interleaved rotary embeddings`);let a=r.inputs[7],u=a?this.graph.initializers.get(a)?.dims:void 0,c=u?u[u.length-1]*2:Number.NaN;if(c!==o)throw new Error(`ONNX: layer ${e} rotates ${c} dims per head, expected ${o}`)}lmHead(){let e=i=>i?.opType==="MatMulNBits"||i?.opType==="MatMul",n=this.graph.nodes.filter(i=>i.name.startsWith("/lm_head/")&&e(i));if(n.length===1)return n[0];if(n.length===0){let i=this.producerOf("logits");if(i?.opType==="Cast"&&(i=this.producerOf(i.inputs[0])),e(i))return i}throw new Error(`ONNX: ${n.length} LM head MatMul nodes`)}finalNorm(){let e=this.lmHead().inputs[0];for(let n=0;e&&n<8;n++){let i=this.producerOf(e);if(!i)break;if(i.opType==="SimplifiedLayerNormalization")return this.init(i.inputs[1]);if(i.opType==="SkipSimplifiedLayerNormalization")return this.init(i.inputs[2]);e=i.inputs[0]}throw new Error("ONNX: can't find the final norm")}embedding(e){let n=this.graph.nodes.find(o=>o.opType==="GatherBlockQuantized");if(n){let o=d=>n.attributes.get(d)?.i,a=o("bits");if(a!==4&&a!==8||o("block_size")!==32||o("quantize_axis")!==1||(o("gather_axis")??0)!==0)throw new Error(`ONNX: ${n.name} is not 4-bit or 8-bit, block 32, quantized along rows`);let u=this.has(n.inputs[0])?void 0:this.producerOf(n.inputs[0]),c=this.init(u?.opType==="Reshape"?u.inputs[0]:n.inputs[0]),h=this.init(n.inputs[2]),l=n.inputs[3]?this.init(n.inputs[3]):null,f=c.dims[0];Xt(c,Me.UINT8,f*e*a/8),Xt(h,Me.FLOAT16,f*e/32),l&&Xt(l,Me.UINT8,a===4?f*Math.ceil(e/64):f*e/32);let p=this.lmHead();if(p.opType==="MatMul")throw new Error("ONNX: the LM head is a float MatMul with its own weights, not the embedding (only a tied head is supported)");if(a===8){if(p.inputs[1]!==c.name)throw new Error(`ONNX: the LM head isn't ${c.name} (only a tied head is supported)`);return{kind:"q8",N:f,quant:c,scales:h,zp:l}}return{kind:"q4",N:f,quant:c,scales:h,zp:l}}let i=this.graph.nodes.find(o=>o.opType==="Gather"&&o.inputs[1]==="input_ids"&&this.has(o.inputs[0]));if(i){let o=this.init(i.inputs[0]);if(o.dataType!==Me.FLOAT16&&o.dataType!==Me.FLOAT)throw new Error(`ONNX: ${o.name} has data type ${o.dataType}, expected float16 or float`);let[a,u]=o.dims;if(o.dims.length!==2||u!==e)throw new Error(`ONNX: ${o.name} is [${o.dims}]`);let c=this.lmHead(),h=this.producerOf(c.inputs[1]),l=h?.attributes.get("perm")?.ints;if(c.opType!=="MatMul"||h?.opType!=="Transpose"||h.inputs[0]!==o.name||l&&(l[0]!==1||l[1]!==0))throw new Error(`ONNX: the LM head isn't ${o.name} (only a tied head is supported)`);return{kind:"float",N:a,weight:o}}let s=this.lmHead(),r=s.opType==="MatMul"?this.producerOf(s.inputs[1]):void 0;if(r?.opType==="Transpose"&&this.has(r.inputs[0])){let o=this.init(r.inputs[0]),a=r.attributes.get("perm")?.ints;if(o.dataType!==Me.FLOAT16&&o.dataType!==Me.FLOAT)throw new Error(`ONNX: ${o.name} has data type ${o.dataType}, expected float16 or float`);if(o.dims.length!==2||o.dims[1]!==e||a&&(a[0]!==1||a[1]!==0))throw new Error(`ONNX: the LM head's ${o.name} is [${o.dims}], not the embedding transposed`);return{kind:"float",N:o.dims[0],weight:o}}if(this.hasNBits("/lm_head/")){let o=this.nbits("/lm_head/");if(o.K!==e)throw new Error(`ONNX: lm_head has K ${o.K}`);return{kind:"q4",N:o.N,quant:o.quant,scales:o.scales,zp:o.zp}}throw new Error("ONNX: no embedding the loader reads")}};function Xt(t,e,n){let i=1;for(let s of t.dims)i*=s;if(t.dataType!==e||i!==n)throw new Error(`ONNX: ${t.name} is type ${t.dataType} [${t.dims}], expected type ${e} with ${n} elements`)}function m2(t,e){let n=e.findIndex(s=>s!=="conv");if(n<0)return!1;if(t.hasNBits(`/model/layers.${n}/attn/gate_proj/`))return!0;let i=t.nbits(`/model/layers.${n}/attn/q_proj/`);return t.consumersOf(i.node.outputs[0]).some(s=>s.opType==="Split")}function g2(t,e){if(typeof t!="object"||t===null)throw new Error("ONNX: config must be the parsed config.json");let n=t,i=typeof n.text_config=="object"&&n.text_config!==null?n.text_config:n,s=(y,b)=>{let S=i[y]??b;if(typeof S!="number")throw new Error(`config.json: ${y} is missing`);return S},r=s("num_hidden_layers"),o=s("hidden_size"),a=s("num_attention_heads"),u=s("head_dim",o/a),c;if(Array.isArray(i.layer_types))c=i.layer_types.map(y=>{if(y==="conv"||y==="full_attention"||y==="sliding_attention"||y==="linear_attention")return y;throw new Error(`config.json: unknown layer type ${String(y)}`)});else if(Array.isArray(i.full_attn_idxs)){let y=new Set(i.full_attn_idxs);c=Array.from({length:r},(b,S)=>y.has(S)?"full_attention":"conv")}else throw new Error("config.json: no layer_types");if(c.length!==r)throw new Error("config.json: layer_types doesn't match num_hidden_layers");let h=i.rope_parameters??{},l=h.full_attention??h,f=h.sliding_attention??l;for(let y of[l,f])if(y.rope_type&&y.rope_type!=="default")throw new Error(`config.json: rope type ${y.rope_type} is not supported`);let p=y=>y.rope_theta??s("rope_theta"),d=y=>Math.round((y.partial_rotary_factor??1)*u),g=e.nbits("/model/layers.0/mlp/gate_proj/").N;if(i.intermediate_size!==void 0&&i.intermediate_size!==g&&!i.block_auto_adjust_ff_dim)throw new Error(`config.json: intermediate_size ${String(i.intermediate_size)} but the weights have ${g}`);let w=e.embedding(o).N;if(i.vocab_size!==void 0&&i.vocab_size!==w)throw new Error(`config.json: vocab_size ${String(i.vocab_size)} but the embedding has ${w} rows`);let v=y=>{let b=i[y];return typeof b=="number"?b:Array.isArray(b)&&typeof b[0]=="number"?b[0]:-1},k=c.includes("linear_attention")?{numKeyHeads:s("linear_num_key_heads"),numValueHeads:s("linear_num_value_heads"),keyHeadDim:s("linear_key_head_dim"),valueHeadDim:s("linear_value_head_dim"),convKernel:s("linear_conv_kernel_dim")}:void 0;if(k&&k.numKeyHeads!==k.numValueHeads)throw new Error("ONNX: Gated DeltaNet with more value heads than key heads isn't supported");return{format:"onnx",hiddenSize:o,intermediateSize:g,numLayers:r,numHeads:a,numKvHeads:s("num_key_value_heads",a),headDim:u,vocabSize:w,layerTypes:c,slidingWindow:s("sliding_window",0),contextLength:s("max_position_embeddings",8192),ropeThetaFull:p(l),ropeThetaSliding:p(f),ropeDimsFull:d(l),ropeDimsSliding:d(f),normEps:s("norm_eps",s("rms_norm_eps",1e-5)),convKernel:k?k.convKernel:s("conv_L_cache"),attentionGate:k?i.attn_output_gate===!0:m2(e,c),...k&&{linear:k,gatePerDim:i.attn_output_gate===!0,ropeFreqDims:d(l)},bosTokenId:v("bos_token_id"),eosTokenId:v("eos_token_id"),padTokenId:v("pad_token_id")}}function Sd(t,e){if(!t.moreData?.length)return e[0];let n=t.graph.path.slice(0,t.graph.path.lastIndexOf("/")+1),i=new Map([t.data,...t.moreData].map((s,r)=>[s.path.startsWith(n)?s.path.slice(n.length):s.path,e[r]]));return s=>{let r=i.get(s.replace(/^(\.\/)+/,""));if(r===void 0)throw new Error(`The graph reads ${s}, which isn't one of the model's files.`);return r}}var i3=t=>"projector"in t?[t.projector,t.preprocessor]:[t.graph,t.data,t.preprocessor],Oi={levels:{off:"none",high:"high"},budget:!0};function qo(t){return t.vision?["text","image"]:["text"]}var Bi={input:["text"],output:["text"],capabilities:["tools","thinking"]},No={input:["text"],output:["text"],capabilities:["tools"]},Ad={levels:{high:"high"},budget:!0},Ed={temperature:.1,top_k:50,repetition_penalty:1.05},Td={temperature:.05,top_k:50,repetition_penalty:1.05},w2={temperature:.1,top_k:50,repetition_penalty:1.1},Md=`

I'll act now: a tool call if one is needed, otherwise a reply.
`,Fd=`

Time to answer now.
`,ql={repo:"LiquidAI/LFM3-1.7B"},Ol={name:"LiquidAI/LFM3-1.7B-GGUF",format:"gguf",files:{kind:"gguf",model:{repo:"LiquidAI/LFM3-1.7B-GGUF",path:"LFM3-1.7B-QAD-Q4_0.gguf"}},tokenizer:{tokenizer:{...ql,path:"tokenizer.json"},config:{...ql,path:"tokenizer_config.json"},chatTemplate:{...ql,path:"chat_template.jinja"}},supports:Bi,size:"1.7b",reasoning:Oi,toolFormat:"lfm3",budgetMessage:Fd,budgetToolMessage:Md,budgetCloses:!0},Ni={repo:"onnx-community/LFM3-1.7B-ONNX"},Bl={name:"onnx-community/LFM3-1.7B-ONNX",format:"onnx",files:{kind:"onnx",graph:{...Ni,path:"onnx/model_q4f16.onnx"},data:{...Ni,path:"onnx/model_q4f16.onnx_data"},config:{...Ni,path:"config.json"},generation:{...Ni,path:"generation_config.json"}},tokenizer:{tokenizer:{...Ni,path:"tokenizer.json"},config:{...Ni,path:"tokenizer_config.json"}},supports:Bi,size:"1.7b",reasoning:Oi,sampling:w2,toolFormat:"lfm3",budgetMessage:Fd,budgetToolMessage:Md,budgetCloses:!0};function nh(t){let e={repo:t.name};return{name:t.name,format:"onnx",files:{kind:"onnx",graph:{...e,path:"onnx/model_q4f16.onnx"},data:{...e,path:"onnx/model_q4f16.onnx_data"},config:{...e,path:"config.json"},generation:{...e,path:"generation_config.json"}},tokenizer:{tokenizer:{...e,path:"tokenizer.json"},config:{...e,path:"tokenizer_config.json"},chatTemplate:{...e,path:"chat_template.jinja"}},supports:t.thinking?Bi:No,size:t.size,...t.thinking&&{reasoning:Ad},sampling:t.thinking?Td:Ed,toolFormat:"lfm2"}}var Dl=nh({name:"LiquidAI/LFM2.5-1.2B-Instruct-ONNX",size:"1.2b",thinking:!1}),Il=nh({name:"LiquidAI/LFM2.5-1.2B-Thinking-ONNX",size:"1.2b",thinking:!0});function ih(t){let e={repo:t.tokenizerRepo},n=t.tokenizerPrefix??"";return{name:t.name,format:"gguf",files:{kind:"gguf",model:{repo:t.name,path:t.file}},tokenizer:{tokenizer:{...e,path:`${n}tokenizer.json`},config:{...e,path:`${n}tokenizer_config.json`},chatTemplate:{...e,path:`${n}chat_template.jinja`}},supports:t.thinking?Bi:No,size:t.size,...t.thinking&&{reasoning:Ad},sampling:t.thinking?Td:Ed,toolFormat:"lfm2"}}var Ll=ih({name:"LiquidAI/LFM2.5-350M-GGUF",file:"LFM2.5-350M-QAD-Q4_0.gguf",size:"350m",thinking:!1,tokenizerRepo:"LiquidAI/LFM2.5-350M-GGUF",tokenizerPrefix:"qad/"}),zl=ih({name:"LiquidAI/LFM2.5-1.2B-Instruct-GGUF",file:"LFM2.5-1.2B-Instruct-QAD-Q4_0.gguf",size:"1.2b",thinking:!1,tokenizerRepo:"LiquidAI/LFM2.5-1.2B-Instruct-GGUF",tokenizerPrefix:"qad/"}),Kl=ih({name:"LiquidAI/LFM2.5-1.2B-Thinking-GGUF",file:"LFM2.5-1.2B-Thinking-Q4_0.gguf",size:"1.2b",thinking:!0,tokenizerRepo:"LiquidAI/LFM2.5-1.2B-Thinking"}),sh={temperature:1,top_k:20,top_p:1,min_p:0,presence_penalty:2,repetition_penalty:1},Rd={...sh,top_p:.95,presence_penalty:1.5},Po={repo:"Qwen/Qwen3.5-2B"},_d={kind:"gguf",model:{repo:"unsloth/Qwen3.5-2B-GGUF",path:"Qwen3.5-2B-Q4_0.gguf"},vision:{projector:{repo:"unsloth/Qwen3.5-2B-GGUF",path:"mmproj-F16.gguf"},preprocessor:{...Po,path:"preprocessor_config.json"}}},Gl={name:"unsloth/Qwen3.5-2B-GGUF",format:"gguf",files:_d,tokenizer:{tokenizer:{...Po,path:"tokenizer.json"},config:{...Po,path:"tokenizer_config.json"},chatTemplate:{...Po,path:"chat_template.jinja"}},supports:{...Bi,input:qo(_d)},size:"2b",reasoning:Oi,sampling:sh,thinkingSampling:Rd,toolFormat:"qwen3.5"},Yt={repo:"onnx-community/Qwen3.5-2B-ONNX"},$d={kind:"onnx",graph:{...Yt,path:"onnx/decoder_model_merged_q4f16.onnx"},data:{...Yt,path:"onnx/decoder_model_merged_q4f16.onnx_data"},config:{...Yt,path:"config.json"},generation:{...Yt,path:"generation_config.json"},vision:{graph:{...Yt,path:"onnx/vision_encoder_q4f16.onnx"},data:{...Yt,path:"onnx/vision_encoder_q4f16.onnx_data"},preprocessor:{...Yt,path:"preprocessor_config.json"}}},jl={name:"onnx-community/Qwen3.5-2B-ONNX",format:"onnx",files:$d,tokenizer:{tokenizer:{...Yt,path:"tokenizer.json"},config:{...Yt,path:"tokenizer_config.json"},chatTemplate:{...Yt,path:"chat_template.jinja"}},supports:{...Bi,input:qo($d)},size:"2b",reasoning:Oi,sampling:sh,thinkingSampling:Rd,toolFormat:"qwen3.5"},Ul=nh({name:"LiquidAI/LFM2.5-350M-ONNX",size:"350m",thinking:!1}),Cd={temperature:0},Nl={repo:"LiquidAI/LFM2-1.2B-Tool"},Wl={name:"LiquidAI/LFM2-1.2B-Tool-GGUF",format:"gguf",files:{kind:"gguf",model:{repo:"LiquidAI/LFM2-1.2B-Tool-GGUF",path:"LFM2-1.2B-Tool-Q4_0.gguf"}},tokenizer:{tokenizer:{...Nl,path:"tokenizer.json"},config:{...Nl,path:"tokenizer_config.json"},chatTemplate:{...Nl,path:"chat_template.jinja"}},supports:No,size:"1.2b",reasoning:void 0,sampling:Cd,toolFormat:"lfm2"},si={repo:"onnx-community/LFM2-1.2B-Tool-ONNX"},Hl={name:"onnx-community/LFM2-1.2B-Tool-ONNX",format:"onnx",files:{kind:"onnx",graph:{...si,path:"onnx/model_q4f16.onnx"},data:{...si,path:"onnx/model_q4f16.onnx_data"},config:{...si,path:"config.json"},generation:{...si,path:"generation_config.json"}},tokenizer:{tokenizer:{...si,path:"tokenizer.json"},config:{...si,path:"tokenizer_config.json"},chatTemplate:{...si,path:"chat_template.jinja"}},supports:No,size:"1.2b",reasoning:void 0,sampling:Cd,toolFormat:"lfm2"},Oo={temperature:.1,min_p:.15,repetition_penalty:1.05},x2={temperature:.1,top_p:1,top_k:50,min_p:0,repetition_penalty:1.1},qs={input:["text","image"],output:["text"],capabilities:["tools"]},v2={input:["text","image"],output:["text"],capabilities:[]},Pd={input:["text","image"],output:["text"],capabilities:["tools","thinking"]};function Bo(t){let e={repo:t.name},n={repo:t.base};return{name:t.name,format:"gguf",files:{kind:"gguf",model:{...e,path:t.file},vision:{projector:{...e,path:t.projector},preprocessor:{...n,path:"processor_config.json"}}},tokenizer:{tokenizer:{...n,path:"tokenizer.json"},config:{...n,path:"tokenizer_config.json"},chatTemplate:{...n,path:"chat_template.jinja"}},supports:t.supports,size:t.size,reasoning:void 0,...t.sampling&&{sampling:t.sampling},toolFormat:t.toolFormat}}function Do(t){let e={repo:t.name},[n,...i]=t.data;return{name:t.name,format:"onnx",files:{kind:"onnx",graph:{...e,path:`onnx/${t.decoder}.onnx`},data:{...e,path:`onnx/${n}`},...i.length>0&&{moreData:i.map(s=>({...e,path:`onnx/${s}`}))},config:{...e,path:"config.json"},generation:{...e,path:"generation_config.json"},vision:{graph:{...e,path:`onnx/${t.encoder}.onnx`},data:{...e,path:`onnx/${t.encoder}.onnx_data`},preprocessor:{...e,path:t.preprocessor}}},tokenizer:{tokenizer:{...e,path:"tokenizer.json"},config:{...e,path:"tokenizer_config.json"},chatTemplate:{...e,path:"chat_template.jinja"}},supports:t.supports,size:t.size,reasoning:void 0,...t.sampling&&{sampling:t.sampling},toolFormat:t.toolFormat}}var Ql={...Bo({name:"LiquidAI/LFM3-VL-2B-GGUF",base:"LiquidAI/LFM3-VL-2B",file:"LFM3-VL-2B-QAD-Q4_0.gguf",projector:"mmproj-LFM3-VL-2B-Q8_0.gguf",size:"2b",supports:Pd,sampling:x2,toolFormat:"lfm3"}),reasoning:Oi},Vl={...Do({name:"LiquidAI/LFM3-VL-2B-ONNX",decoder:"decoder_q4f16",data:["decoder_q4f16.onnx_data"],encoder:"vision_encoder_q8",preprocessor:"processor_config.json",size:"2b",supports:Pd,toolFormat:"lfm3"}),reasoning:Oi},Xl=Bo({name:"LiquidAI/LFM2.5-VL-3B-GGUF",base:"LiquidAI/LFM2.5-VL-3B",file:"LFM2.5-VL-3B-Q4_0.gguf",projector:"mmproj-LFM2.5-VL-3B-Q8_0.gguf",size:"3b",supports:qs,toolFormat:"lfm2"}),Yl=Do({name:"LiquidAI/LFM2.5-VL-3B-ONNX",decoder:"decoder_model_merged_q4",data:["decoder_model_merged_q4.onnx_data_2","decoder_model_merged_q4.onnx_data_3","decoder_model_merged_q4.onnx_data_4","decoder_model_merged_q4.onnx_data_1"],encoder:"vision_encoder_q8",preprocessor:"preprocessor_config.json",size:"3b",supports:qs,toolFormat:"lfm2"}),Jl=Bo({name:"LiquidAI/LFM2.5-VL-1.6B-GGUF",base:"LiquidAI/LFM2.5-VL-1.6B",file:"LFM2.5-VL-1.6B-Q4_0.gguf",projector:"mmproj-LFM2.5-VL-1.6b-Q8_0.gguf",size:"1.6b",supports:qs,sampling:Oo,toolFormat:"lfm2"}),Zl=Do({name:"LiquidAI/LFM2.5-VL-1.6B-ONNX",decoder:"decoder_q4",data:["decoder_q4.onnx_data"],encoder:"embed_images_q8",preprocessor:"processor_config.json",size:"1.6b",supports:v2,sampling:Oo,toolFormat:"lfm2"}),eh=Bo({name:"LiquidAI/LFM2.5-VL-450M-GGUF",base:"LiquidAI/LFM2.5-VL-450M",file:"LFM2.5-VL-450M-Q4_0.gguf",projector:"mmproj-LFM2.5-VL-450m-Q8_0.gguf",size:"450m",supports:qs,sampling:Oo,toolFormat:"lfm2"}),th=Do({name:"LiquidAI/LFM2.5-VL-450M-ONNX",decoder:"decoder_model_merged_q4",data:["decoder_model_merged_q4.onnx_data"],encoder:"vision_encoder_q8",preprocessor:"preprocessor_config.json",size:"450m",supports:qs,sampling:Oo,toolFormat:"lfm2"}),y2=[Ol.name,Bl.name,Dl.name,Il.name,Ul.name,Ll.name,zl.name,Kl.name,Gl.name,jl.name,Wl.name,Hl.name,Ql.name,Vl.name,Xl.name,Yl.name,Jl.name,Zl.name,eh.name,th.name],Io={[Ol.name]:Ol,[Bl.name]:Bl,[Dl.name]:Dl,[Il.name]:Il,[Ul.name]:Ul,[Ll.name]:Ll,[zl.name]:zl,[Kl.name]:Kl,[Gl.name]:Gl,[jl.name]:jl,[Wl.name]:Wl,[Hl.name]:Hl,[Ql.name]:Ql,[Vl.name]:Vl,[Xl.name]:Xl,[Yl.name]:Yl,[Jl.name]:Jl,[Zl.name]:Zl,[eh.name]:eh,[th.name]:th},rh=new Map,Lo=t=>typeof t=="string"&&Object.hasOwn(Io,t);function ri(t){return Lo(t)?Io[t]:rh.get(t)}function Ns(t){Lo(t.name)||rh.set(t.name,t)}var s3=()=>[...y2,...rh.keys()];function pn(t){let e=ri(t);if(!e)throw new Error(`${t} wasn't resolved before its meta was read.`);return e}var Os=t=>/^https?:\/\//.test(t.repo)?`${t.repo}/${t.path}`:`https://huggingface.co/${t.repo}/resolve/main/${t.path}`;function zo(t,e){if(e!==void 0)return e;let n=t?.chat_template;if(typeof n=="string")return n;if(Array.isArray(n)){let i=n.filter(s=>!!s&&typeof s=="object"&&typeof s.template=="string");return(i.find(s=>s.name==="default")??(i.length===1?i[0]:void 0))?.template}}var Je=class extends Error{code;constructor(e,n,i){super(n,i),this.name="WebGLLMError",this.code=e}},b2=t=>!t.message&&!t.filename;function a3(t){return new Je("worker-failed",b2(t)?"The worker failed to load its script, so it can't run models.":`The model's worker failed: ${t.message||"an error in its code."}`)}var qd=500;function u3(t,e){if(!e||!(t instanceof Error)||t.name==="AbortError")return t;let n=e.length>qd?`\u2026${e.slice(-qd)}`:e,i=`${t.message} Output so far: \`${n}\``;return t instanceof Je?new Je(t.code,i,{cause:t}):new Error(i,{cause:t})}function c3(t,e){return e?new Je(e,t):new Error(t)}function oh(t){let e=t?.reason;return e instanceof DOMException&&e.name==="AbortError"?e:new DOMException("The operation was aborted.","AbortError")}function Nd(t){if(t?.aborted)throw oh(t)}function Od(t,e){return e?e.aborted?(t.catch(()=>{}),Promise.reject(oh(e))):new Promise((n,i)=>{let s=()=>i(oh(e));e.addEventListener("abort",s,{once:!0}),t.then(r=>{e.removeEventListener("abort",s),n(r)},r=>{e.removeEventListener("abort",s),i(r)})}):t}var Cn=t=>Math.ceil(t/32),ah=(t,e,n)=>((t>>2)*n+e)*4+(t&3);function Ko(t,e,n,i){if(t%4)throw new Error(`A projection of ${t} rows isn't in groups of 4.`);let s=Cn(e);return{N:t,K:e,bits:n,data:new Uint8Array(t*s*(n===4?16:32)).fill(n===4?136:128),scales:new Float32Array(t*s),zeros:i?new Uint8Array(t*s).fill(n===4?8:128):null}}function Bd(t,e,n,i){let{N:s,K:r,bits:o,blockSize:a}=t;if(a%32||o===4&&a!==32)throw new Error(`MatMulNBits blocks of ${a} ${o}-bit weights aren't read.`);let u=Math.ceil(r/a),c=Cn(r),h=a/32,l=Ko(s,r,o,i!==null),f=Qe(),p=new DataView(n.buffer,n.byteOffset,n.byteLength),d=g=>t.scaleBytes===2?f[p.getUint16(g*2,!0)]:p.getFloat32(g*4,!0);if(n.length<s*u*t.scaleBytes)throw new Error("MatMulNBits scales are too short.");if(o===4){if(e.length<s*c*16)throw new Error("MatMulNBits weights are too short.");l.data.set(e.subarray(0,s*c*16))}else{let g=u*a;if(e.length<s*g)throw new Error("MatMulNBits weights are too short.");for(let w=0;w<s;w++)l.data.set(e.subarray(w*g,w*g+r),w*c*32)}let m=o===4?Math.ceil(u/2):u;if(i&&i.length<s*m)throw new Error("MatMulNBits zero points are too short.");for(let g=0;g<s;g++)for(let w=0;w<c;w++){let v=Math.floor(w/h),x=ah(g,w,c);l.scales[x]=d(g*u+v),i&&l.zeros&&(l.zeros[x]=o===4?i[g*m+(v>>1)]>>((v&1)<<2)&15:i[g*m+v])}return l}function uh(t,e,n){if(t.length!==e*n)throw new Error(`A ${e} \xD7 ${n} projection has ${t.length} values.`);let i=Ko(e,n,8,!1),s=Cn(n);for(let r=0;r<e;r++)for(let o=0;o<s;o++){let a=r*n+o*32,u=Math.min(32,n-o*32),c=0;for(let f=0;f<u;f++)c=Math.max(c,Math.abs(t[a+f]));let h=c/127;if(i.scales[ah(r,o,s)]=h,!(h>0))continue;let l=(r*s+o)*32;for(let f=0;f<u;f++){let p=t[a+f]/h+128.5|0;i.data[l+f]=p<1?1:p>255?255:p}}return i}function Dd(t,e,n){if(n%32)throw new Error(`Q8_0 rows of ${n} weights aren't whole blocks.`);let i=n/32;if(t.length<e*i*34)throw new Error("Q8_0 data is too short.");let s=Ko(e,n,8,!1),r=Qe();for(let o=0;o<e;o++)for(let a=0;a<i;a++){let u=(o*i+a)*34;s.scales[ah(o,a,i)]=r[t[u]|t[u+1]<<8];let c=(o*i+a)*32;for(let h=0;h<32;h++)s.data[c+h]=t[u+2+h]^128}return s}function k2(t){if(t.length===1)return t[0];let{K:e,bits:n}=t[0];if(t.some(u=>u.K!==e||u.bits!==n))throw new Error("Projections of different shapes or bits can't be read as one.");let i=t.reduce((u,c)=>u+c.N,0),s=t.some(u=>u.zeros),r=Ko(i,e,n,s),o=0,a=0;for(let u of t)r.data.set(u.data,o),r.scales.set(u.scales,a),r.zeros&&u.zeros&&r.zeros.set(u.zeros,a),o+=u.data.length,a+=u.scales.length;return r}function Bs(t){if(t.length===1)return t[0];let e=k2(t.map(s=>s.m));if(t.every(s=>!s.bias))return{m:e,bias:null};let n=new Float32Array(e.N),i=0;for(let s of t)s.bias&&n.set(s.bias,i),i+=s.m.N;return{m:e,bias:n}}function oi(t){let e=(n,i)=>{if(!Number.isInteger(n)||n<=0)throw new Error(`The vision encoder's ${i} isn't one webgllm's encoder runs.`)};if(e(t.width/4,"width"),e(t.headDim/4,"head size"),e(t.heads/t.kvHeads,"key and value heads"),e(t.ffn/4,"MLP width"),e(t.outWidth/4,"output width"),e(t.mergerWidth/4,"projector width"),e(t.width/32,"width"),e(t.patchValues/32,"patch size"),e(t.patchValues/4,"patch size"),e(t.merge,"merge size"),t.heads*t.headDim!==t.width)throw new Error("The vision encoder's heads don't fill its width.");if(t.rope&&t.headDim%8)throw new Error("The vision encoder's RoPE needs heads of a multiple of 8 dims.");if(!t.layers.length)throw new Error("The vision encoder has no blocks.");return t}var ch=class{model;constructor(e){this.model=new Ps(ii(e))}get nodes(){return this.model.graph.nodes}source(e){let n=this.model.producerOf(e);for(;n&&(n.opType==="Cast"||n.opType==="Reshape"||n.opType==="Transpose");)n=this.model.producerOf(n.inputs[0]);return n}linear(e,n){let i=this.model.wideNBits(e),s=this.model.consumersOf(i.node.outputs[0]).find(o=>o.opType==="Add"&&o.inputs.some(a=>this.model.has(a))),r=s?.inputs.map(o=>this.model.has(o)?this.model.init(o):null).find(o=>o!==null)??null;if(n!==(r!==null))throw new Error(`ONNX: ${e} has ${r?"a":"no"} bias`);return r&&Xt(r,r.dataType,i.N),{w:i,bias:r,out:s&&r?s.outputs[0]:i.node.outputs[0]}}normBefore(e,n){let i=this.source(e.node.inputs[0]);if(i?.opType!==n)throw new Error(`ONNX: no ${n} before ${e.name}`);return{node:i,weight:this.model.init(i.inputs[1]),bias:n==="LayerNormalization"?this.model.init(i.inputs[2]):null}}gelu(e){let n=this.model.consumersOf(e).find(i=>i.opType==="Gelu"||i.opType==="FastGelu");if(!n)throw new Error(`ONNX: no GELU after ${e}`);return n.opType==="FastGelu"||n.attributes.get("approximate")?.s==="tanh"?"tanh":"erf"}attr(e,n){return e.attributes.get(n)?.i}heads(){let e=this.nodes.find(i=>i.opType==="MultiHeadAttention"),n=e&&this.attr(e,"num_heads");if(!n)throw new Error("ONNX: the encoder's attention has no head count");return n}merge(e,n){let i=Math.round(Math.sqrt(e.w.K/n));if(i*i*n!==e.w.K)throw new Error("ONNX: the merger's input isn't a square block of patches");return i}};function _2(t){let{model:e}=t,n=t.linear("/model/embeddings/patch_embed/",!0),i=t.nodes.find(b=>b.opType==="GatherBlockQuantized");if(!i)throw new Error("ONNX: no position table (GatherBlockQuantized)");if(t.attr(i,"bits")!==4||t.attr(i,"block_size")!==32||(t.attr(i,"quantize_axis")??1)!==1)throw new Error("ONNX: the position table isn't 4-bit, blocks of 32 along its rows");let s=e.init(i.inputs[0]),r=e.init(i.inputs[2]),o=i.inputs[3]?e.init(i.inputs[3]):null,a=n.w.N,u=s.dims[0],c=Math.round(Math.sqrt(u));if(c*c!==u||s.dims[1]*2!==a)throw new Error(`ONNX: the position table is ${s.dims.join("\xD7")}, expected a square grid of ${a}-wide rows`);let h=t.nodes.find(b=>b.opType==="RotaryEmbedding");if(!h)throw new Error("ONNX: no RotaryEmbedding");if(t.attr(h,"interleaved")===1)throw new Error("ONNX: interleaved RoPE in the encoder");let l=t.nodes.find(b=>b.opType==="MatMul"&&e.has(b.inputs[1])&&e.init(b.inputs[1]).dims.length===2&&e.init(b.inputs[1]).dims[0]===1);if(!l)throw new Error("ONNX: no RoPE frequencies");let f=e.init(l.inputs[1]),p=[],d=1e-6;for(let b=0;e.hasNBits(`/model/layers.${b}/attn/qkv/`);b++){let S=`/model/layers.${b}/`,$=t.linear(`${S}attn/qkv/`,!0),T=t.linear(`${S}mlp/linear_fc1/`,!0),O=t.normBefore($.w,"LayerNormalization");b===0&&(d=O.node.attributes.get("epsilon")?.f??d),p.push({type:"attention",norm1:O,qkv:[$],proj:t.linear(`${S}attn/proj/`,!0),norm2:t.normBefore(T.w,"LayerNormalization"),fc1:[T],fc2:t.linear(`${S}mlp/linear_fc2/`,!0)})}if(!p.length)throw new Error("ONNX: no encoder blocks");let m=t.linear("/model/merger/linear1/",!0),g=t.linear("/model/merger/linear2/",!0),w=t.normBefore(m.w,"LayerNormalization"),v=t.nodes.find(b=>b.opType==="MultiHeadAttention"),x=v?t.attr(v,"num_heads"):t.attr(h,"num_heads");if(!x)throw new Error("ONNX: the encoder's attention has no head count");let k=a/x,y=t.attr(h,"rotary_embedding_dim")??k;if(y!==k||f.dims[1]*4!==k)throw new Error(`ONNX: the encoder's RoPE rotates ${y} of ${k} dims`);return{config:{width:a,heads:x,kvHeads:x,headDim:k,ffn:p[0].fc1[0].w.N,mergerWidth:m.w.N,outWidth:g.w.N,patchValues:n.w.K,merge:t.merge(m,a),layers:p.map(()=>"attention"),norm:"layer",eps:d,mergerEps:w.node.attributes.get("epsilon")?.f??d,mlp:t.gelu(p[0].fc1[0].out),mergerAct:t.gelu(m.out),grid:c,interpolation:"corners",rope:!0,qkNorm:!1,positions:"grid"},patch:n,table:{kind:"q4",quant:s,scales:r,zp:o},invFreq:{kind:"values",tensor:f},blocks:p,merger:{norm:w,linear1:m,linear2:g}}}function $2(t){let{model:e}=t,n=t.linear("/model/embeddings/patch_embedding/",!0),i=n.w.N,s=t.nodes.find(g=>g.opType==="Resize"&&e.has(g.inputs[0]));if(!s)throw new Error("ONNX: no position table (a Resize of a constant)");let r=e.init(s.inputs[0]),o=r.dims[2];if(r.dims.length!==4||r.dims[0]!==1||r.dims[1]!==i||r.dims[3]!==o)throw new Error(`ONNX: the position table is ${r.dims.join("\xD7")}, expected 1\xD7${i}\xD7 a square grid`);let a=s.attributes.get("mode")?.s,u=s.attributes.get("coordinate_transformation_mode")?.s??"half_pixel";if(a!=="linear"||u!=="half_pixel")throw new Error(`ONNX: the position table is resized ${a}, ${u}; the encoder interpolates linear, half_pixel`);let c=[],h=new Set,l=1e-6;for(let g=0;e.hasNBits(`/model/layers.${g}/attn/q_proj/`);g++){let w=`/model/layers.${g}/`,v=t.linear(`${w}attn/q_proj/`,!0),x=t.linear(`${w}mlp/fc1/`,!0),k=t.normBefore(v.w,"LayerNormalization"),y=t.normBefore(x.w,"LayerNormalization");h.add(k.node).add(y.node),g===0&&(l=k.node.attributes.get("epsilon")?.f??l),c.push({type:"attention",norm1:k,qkv:[v,t.linear(`${w}attn/k_proj/`,!0),t.linear(`${w}attn/v_proj/`,!0)],proj:t.linear(`${w}attn/out_proj/`,!0),norm2:y,fc1:[x],fc2:t.linear(`${w}mlp/fc2/`,!0)})}if(!c.length)throw new Error("ONNX: no encoder blocks");let f=t.nodes.filter(g=>g.opType==="LayerNormalization"&&!h.has(g));if(f.length!==1)throw new Error(`ONNX: ${f.length} LayerNorms after the encoder's blocks, expected the projector's one`);let p=t.linear("/model/multimodal_projector/linear_1/",!0),d=t.linear("/model/multimodal_projector/linear_2/",!0),m=t.heads();return{config:{width:i,heads:m,kvHeads:m,headDim:i/m,ffn:c[0].fc1[0].w.N,mergerWidth:p.w.N,outWidth:d.w.N,patchValues:n.w.K,merge:t.merge(p,i),layers:c.map(()=>"attention"),norm:"layer",eps:l,mergerEps:f[0].attributes.get("epsilon")?.f??l,mlp:t.gelu(c[0].fc1[0].out),mergerAct:t.gelu(p.out),grid:o,interpolation:t.attr(s,"antialias")===1?"antialias":"half-pixel",rope:!1,qkNorm:!1,positions:"sequence"},patch:n,table:{kind:"float",values:r},blocks:c,merger:{norm:{weight:e.init(f[0].inputs[1]),bias:e.init(f[0].inputs[2])},linear1:p,linear2:d}}}function S2(t){let{model:e}=t,n="/vision_encoder/",i=t.linear(`${n}patchifier/`,!1),s=i.w.N,r="SimplifiedLayerNormalization",o=e.consumersOf(i.out).find(v=>v.opType===r);if(!o)throw new Error("ONNX: no norm after the patch projection");let a=t.nodes.find(v=>v.opType==="RotaryEmbedding");if(!a)throw new Error("ONNX: no RotaryEmbedding");if(t.attr(a,"interleaved")===1)throw new Error("ONNX: interleaved RoPE in the encoder");let u=t.nodes.find(v=>v.opType==="Gather"&&v.name.includes("/rope/sin/")&&e.has(v.inputs[0]));if(!u)throw new Error("ONNX: no RoPE sin table");let c=e.init(u.inputs[0]),h=t.heads(),l=s/h;if(c.dims.length!==2||c.dims[0]<2||c.dims[1]*4!==l)throw new Error(`ONNX: the encoder's RoPE table is ${c.dims.join("\xD7")} for heads of ${l}`);let f=[],p=1e-5,d=h;for(let v=0;;v++){let x=`${n}layers.${v}/`,k=e.hasNBits(`${x}conv/in_proj/`);if(!k&&!e.hasNBits(`${x}attn/q_proj/`))break;let y=t.linear(`${x}mlp/gate_up/`,!1),b={norm2:t.normBefore(y.w,r),fc1:[y],fc2:t.linear(`${x}mlp/w2/`,!1)};if(k){let L=t.linear(`${x}conv/in_proj/`,!1),_=t.nodes.find(P=>P.opType==="Conv"&&P.name.startsWith(x));if(!_)throw new Error(`ONNX: no convolution in layer ${v}`);let E=e.init(_.inputs[1]),C=_.attributes.get("pads")?.ints;if(E.dims.join()!==`${s},1,3,3`||t.attr(_,"group")!==s||!C?.every(P=>P===1))throw new Error(`ONNX: layer ${v}'s convolution isn't 3 \xD7 3 depthwise, padded by 1`);let F=e.consumersOf(L.out).find(P=>P.opType==="Split"),R=F&&e.consumersOf(F.outputs[0]).find(P=>P.opType==="Mul");if(!F||F.outputs.length!==3||!R?.inputs.includes(F.outputs[2]))throw new Error(`ONNX: layer ${v}'s in-projection isn't split into B, C, x`);let N=t.normBefore(L.w,r);f.length||(p=N.node.attributes.get("epsilon")?.f??p),f.push({type:"conv",norm1:N,inProj:L,kernel:E,outProj:t.linear(`${x}conv/out_proj/`,!1),...b});continue}let S=t.linear(`${x}attn/q_proj/`,!1),$=t.linear(`${x}attn/k_proj/`,!1),T=L=>{let _=t.nodes.find(C=>C.opType===r&&C.name.startsWith(`${x}attn/${L}_norm/`));if(!_)throw new Error(`ONNX: layer ${v} has no ${L} norm`);let E=e.init(_.inputs[1]);return Xt(E,E.dataType,l),E};d=$.w.N/l;let O=t.normBefore(S.w,r);f.length||(p=O.node.attributes.get("epsilon")?.f??p),f.push({type:"attention",norm1:O,qkv:[S,$,t.linear(`${x}attn/v_proj/`,!1)],qNorm:T("q"),kNorm:T("k"),proj:t.linear(`${x}attn/out_proj/`,!1),...b})}if(!f.length)throw new Error("ONNX: no encoder blocks");let m=t.linear("/vision_projector/linear_1/",!0),g=t.linear("/vision_projector/linear_2/",!0),w=t.normBefore(m.w,"LayerNormalization");return{config:{width:s,heads:h,kvHeads:d,headDim:l,ffn:f[0].fc2.w.K,mergerWidth:m.w.N,outWidth:g.w.N,patchValues:i.w.K,merge:t.merge(m,s),layers:f.map(v=>v.type),norm:"rms",eps:p,mergerEps:w.node.attributes.get("epsilon")?.f??1e-6,mlp:"swiglu",mergerAct:t.gelu(m.out),grid:0,interpolation:"corners",rope:!0,qkNorm:!0,positions:"sequence"},patch:i,patchNorm:{weight:e.init(o.inputs[1]),bias:null},invFreq:{kind:"sin",tensor:c},blocks:f,merger:{norm:w,linear1:m,linear2:g}}}function Ds(t){let e=new ch(t),n=e.model.hasNBits("/vision_encoder/patchifier/")?S2(e):e.model.hasNBits("/model/embeddings/patch_embedding/")?$2(e):_2(e);oi(n.config);let{config:i}=n,s=i.kvHeads*i.headDim,r=i.mlp==="swiglu";for(let[h,l]of n.blocks.entries()){let f=m=>m.reduce((g,w)=>g+w.w.N,0),p=(m,g,w)=>m.w.N===g&&m.w.K===w;if(!(f(l.fc1)===(r?2:1)*i.ffn&&l.fc1.every(m=>m.w.K===i.width)&&p(l.fc2,i.width,i.ffn)&&(l.type==="attention"?f(l.qkv)===i.width+2*s&&l.qkv.every(m=>m.w.K===i.width)&&p(l.proj,i.width,i.width):p(l.inProj,3*i.width,i.width)&&p(l.outProj,i.width,i.width))))throw new Error(`ONNX: the encoder's block ${h} doesn't have the first one's shapes`)}let o=[],a=h=>{h&&o.push({key:h.name,tensor:h})},u=h=>{a(h.w.quant),a(h.w.scales),a(h.w.zp),a(h.bias)},c=h=>{a(h.weight),a(h.bias)};u(n.patch),n.table?.kind==="q4"?(a(n.table.quant),a(n.table.scales),a(n.table.zp)):a(n.table?.values),a(n.invFreq?.tensor),n.patchNorm&&c(n.patchNorm);for(let h of n.blocks)c(h.norm1),h.type==="attention"?(h.qkv.forEach(u),a(h.qNorm),a(h.kNorm),u(h.proj)):(u(h.inProj),a(h.kernel),u(h.outProj)),c(h.norm2),h.fc1.forEach(u),u(h.fc2);return c(n.merger.norm),u(n.merger.linear1),u(n.merger.linear2),{...n,reads:o,bits:n.blocks[0].fc2.w.bits,zeros:n.blocks[0].fc2.w.zp!==null}}function A2(t,e){if(t.dataType===Me.FLOAT16)return Ot(e);if(t.dataType===Me.FLOAT)return new Float32Array(e.slice().buffer);throw new Error(`ONNX: ${t.name} has data type ${t.dataType}, expected float16 or float`)}function E2(t,e,n,i,s){let r=s/32,o=Math.ceil(r/2),a=new Float32Array(i*s);for(let u=0;u<i;u++)for(let c=0;c<s;c++){let h=t[u*(s/2)+(c>>1)],l=c&1?h>>4:h&15,f=c>>5,p=n?n[u*o+(f>>1)]>>((f&1)<<2)&15:8;a[u*s+c]=(l-p)*e[u*r+f]}return a}async function*Id(t){let e=t.graph instanceof Uint8Array?t.graph:await t.graph.read(0,t.graph.size),n=Ds(e),i=new Et;for(let{key:p,tensor:d}of n.reads){let m=qi(d);if(d.raw){if(d.raw.length!==m)throw new Error(`ONNX: ${p} has ${d.raw.length} bytes, expected ${m}`);i.add({key:p,source:t.data,offset:0,length:m,bytes:d.raw});continue}if(!d.external||d.external.length!==m)throw new Error(`ONNX: ${p} isn't in the external data file`);i.add({key:p,source:t.data,offset:d.external.offset,length:m})}let s=async p=>A2(p,await i.take(p.name)),r=async p=>{let{w:d}=p,m=await i.take(d.quant.name),g=await i.take(d.scales.name),w=d.zp?await i.take(d.zp.name):null;return{m:Bd({N:d.N,K:d.K,bits:d.bits,blockSize:d.blockSize,scaleBytes:d.scales.dataType===Me.FLOAT16?2:4},m,g,w),bias:p.bias?await s(p.bias):null}},o=async p=>{let d=[];for(let m of p)d.push(await r(m));return Bs(d)},a=async p=>({weight:await s(p.weight),bias:p.bias?await s(p.bias):null}),{config:u}=n;yield{kind:"config",config:u};let c=await r(n.patch),h;if(n.table?.kind==="q4"){let p=await i.take(n.table.quant.name),d=await s(n.table.scales),m=n.table.zp?await i.take(n.table.zp.name):null;h=E2(p,d,m,u.grid*u.grid,u.width)}else if(n.table){let p=await s(n.table.values),d=u.grid*u.grid;h=new Float32Array(d*u.width);for(let m=0;m<u.width;m++)for(let g=0;g<d;g++)h[g*u.width+m]=p[m*d+g]}let l;if(n.invFreq){let p=await s(n.invFreq.tensor);if(n.invFreq.kind==="values")l=p;else{let d=u.headDim/4;l=new Float32Array(d);for(let m=0;m<d;m++){if(p[m]!==0||!(p[d+m]>0&&p[d+m]<1))throw new Error("ONNX: the encoder's RoPE table isn't sin(position \xB7 frequency)");l[m]=Math.asin(p[d+m])}}}let f=n.patchNorm?await a(n.patchNorm):void 0;yield{kind:"patch",patch:c,...h&&{positions:h},...l&&{invFreq:l},...f&&{norm:f}};for(let[p,d]of n.blocks.entries()){let m=await a(d.norm1),g;if(d.type==="attention"){let w=await o(d.qkv),v=d.qNorm?await s(d.qNorm):void 0,x=d.kNorm?await s(d.kNorm):void 0,k=await r(d.proj);g={type:"attention",norm1:m,qkv:w,...v&&{qNorm:v},...x&&{kNorm:x},proj:k,norm2:await a(d.norm2),fc1:await o(d.fc1),fc2:await r(d.fc2)}}else{let w=await r(d.inProj),v=await s(d.kernel),x=await r(d.outProj);g={type:"conv",norm1:m,inProj:w,kernel:v,outProj:x,norm2:await a(d.norm2),fc1:await o(d.fc1),fc2:await r(d.fc2)}}yield{kind:"block",index:p,value:g}}yield{kind:"merger",norm:await a(n.merger.norm),linear1:await r(n.merger.linear1),linear2:await r(n.merger.linear2)}}var Ld=["lfm2","lfm3vl","qwen3vl_merger"],zd={lfm2:{merge:"clip.vision.projector.scale_factor",channelLast:!0,positions:"antialias",ropeTheta:null,tower:!1,qkv:["attn_q","attn_k","attn_v"],mergerNorm:"v.post_ln",merger:["mm.1","mm.2"],place:"sequence"},lfm3vl:{merge:"clip.vision.spatial_merge_size",channelLast:!1,positions:null,ropeTheta:1e6,tower:!0,qkv:["attn_q","attn_k","attn_v"],mergerNorm:"mm.input_norm",merger:["mm.0","mm.2"],place:"sequence"},qwen3vl_merger:{merge:"clip.vision.spatial_merge_size",channelLast:!1,positions:"corners",ropeTheta:1e4,tower:!1,qkv:["attn_qkv"],mergerNorm:"v.post_ln",merger:["mm.0","mm.2"],place:"grid"}};async function Is(t){let e=await _i(t),n=e.metadata;if(n.get("general.architecture")!=="clip")throw new Error("GGUF: not a vision projector (general.architecture isn't clip)");let i=n.get("clip.vision.projector_type")??n.get("clip.projector_type");if(typeof i!="string"||!Ld.includes(i))throw new Error(`GGUF: a "${String(i)}" projector; webgllm runs ${Ld.join(", ")}`);let s=zd[i],r=(w,v)=>{let x=n.get(w)??v;if(typeof x!="number")throw new Error(`GGUF: ${w} is missing`);return x},o=w=>{let v=e.tensors.get(w);if(!v)throw new Error(`GGUF: no tensor ${w}`);return v};for(let w of e.tensors.values())if(w.type!==ge.F32&&w.type!==ge.F16&&w.type!==ge.Q8_0)throw new Error(`GGUF: ${w.name} has tensor type ${w.type}, which the vision loader doesn't take (Q8_0, F16, F32 do)`);let a=r("clip.vision.embedding_length"),u=r("clip.vision.attention.head_count"),c=r("clip.vision.block_count"),h=r("clip.vision.patch_size"),l=r("clip.vision.attention.layer_norm_epsilon"),f=[];for(let w=0;w<c;w++)f.push(e.tensors.has(`v.blk.${w}.conv2d_in_proj.weight`)?"conv":"attention");if(e.tensors.has("mm.input_norm.weight")!==(s.mergerNorm==="mm.input_norm"))throw new Error("GGUF: this projector's input norm isn't where webgllm's encoder applies one");if(e.tensors.has("v.pre_ln.weight")||[...e.tensors.keys()].some(w=>w.includes("deepstack")))throw new Error("GGUF: this projector has a pre-norm or deepstack layers, which webgllm's encoder doesn't run");let p=s.channelLast?1:e.tensors.has("v.patch_embd.weight.1")?2:1,d=s.positions?o("v.position_embd.weight"):null,m=d?Math.round(Math.sqrt(d.dims[1])):0;if(d&&(m*m!==d.dims[1]||d.dims[0]!==a))throw new Error(`GGUF: the position table is ${d.dims.join("\xD7")}, expected ${a} by a square grid`);let g=oi({width:a,heads:u,kvHeads:s.tower?r("clip.vision.attention.head_count_kv",u):u,headDim:a/u,ffn:r("clip.vision.feed_forward_length"),mergerWidth:o(`${s.merger[0]}.weight`).dims[1],outWidth:r("clip.vision.projection_dim"),patchValues:3*p*h*h,merge:r(s.merge),layers:f,norm:s.tower?"rms":"layer",eps:l,mergerEps:s.tower?1e-6:l,mlp:s.tower?"swiglu":"tanh",mergerAct:"erf",grid:m,interpolation:s.positions??"corners",rope:s.ropeTheta!==null,qkNorm:s.tower,positions:s.place});return{header:e,config:g,type:i,bits:8,zeros:!1}}function Go(t,e){if(t.type===ge.F32)return Ss(e);if(t.type===ge.F16)return Ot(e);throw new Error(`GGUF: ${t.name} has tensor type ${t.type}, expected F32 or F16`)}function T2(t,e){let[n,i]=t.dims;if(t.dims.length!==2)throw new Error(`GGUF: ${t.name} is [${t.dims}], expected a matrix`);return t.type===ge.Q8_0?Dd(e,i,n):uh(Go(t,e),i,n)}async function*Kd(t){let{header:e,config:n,type:i}=await Is(t),s=zd[i],r=s.tower,o=E=>{let C=e.tensors.get(E);if(!C)throw new Error(`GGUF: no tensor ${E}`);if(!Number.isFinite(C.byteLength))throw new Error(`GGUF: ${E} has tensor type ${C.type}, which the vision loader doesn't take`);return C},a=new Et,u=E=>{let C=o(E);a.add({key:E,source:t,offset:C.offset,length:C.byteLength})},c=E=>e.tensors.has(E),h=E=>[`${E}.weight`,...c(`${E}.bias`)?[`${E}.bias`]:[]],l=h,f=Number(e.metadata.get("clip.vision.patch_size")),p=n.patchValues/(3*f*f),d=["v.patch_embd.weight",...p===2?["v.patch_embd.weight.1"]:[]];for(let E of d)u(E);c("v.patch_embd.bias")&&u("v.patch_embd.bias"),n.grid&&u("v.position_embd.weight"),r&&u("v.embedding_norm.weight");let m=n.layers.map((E,C)=>{let F=`v.blk.${C}.`,R=r?["ffn_gate","ffn_up","ffn_down"]:["ffn_up","ffn_down"],N=E==="conv"?["conv2d_in_proj","conv2d_out_proj"]:[...s.qkv,"attn_out"],P=E==="conv"?[`${F}conv2d_spatial.weight`]:r?[`${F}attn_q_norm.weight`,`${F}attn_k_norm.weight`]:[];return[...l(`${F}ln1`),...N.flatMap(D=>h(F+D)),...P,...l(`${F}ln2`),...R.flatMap(D=>h(F+D))]});for(let E of m)E.forEach(u);let{mergerNorm:g}=s,[w,v]=s.merger;for(let E of[...l(g),...h(w),...h(v)])u(E);let x=async E=>({info:o(E),bytes:await a.take(E)}),k=async E=>{let{info:C,bytes:F}=await x(E);return Go(C,F)},y=async E=>{let{info:C,bytes:F}=await x(`${E}.weight`);return{m:T2(C,F),bias:c(`${E}.bias`)?await k(`${E}.bias`):null}},b=async E=>({weight:await k(`${E}.weight`),bias:c(`${E}.bias`)?await k(`${E}.bias`):null});yield{kind:"config",config:n};let S=n.width,$=new Float32Array(S*n.patchValues);for(let[E,C]of d.entries()){let{info:F,bytes:R}=await x(C);if(F.dims.join()!==`${f},${f},3,${S}`)throw new Error(`GGUF: ${C} is [${F.dims}], expected [${f}, ${f}, 3, ${S}]`);let N=Go(F,R);for(let P=0;P<S;P++)for(let D=0;D<3;D++)for(let M=0;M<f;M++)for(let I=0;I<f;I++){let B=s.channelLast?(M*f+I)*3+D:((D*p+E)*f+M)*f+I;$[P*n.patchValues+B]=N[((P*3+D)*f+M)*f+I]}}let T={m:uh($,S,n.patchValues),bias:c("v.patch_embd.bias")?await k("v.patch_embd.bias"):null},O;n.grid&&(O=await k("v.position_embd.weight"));let L=r?{weight:await k("v.embedding_norm.weight"),bias:null}:void 0,_;if(s.ropeTheta!==null){let E=n.headDim/4,C=s.ropeTheta;_=Float32Array.from({length:E},(F,R)=>C**(-R/E))}yield{kind:"patch",patch:T,...O&&{positions:O},..._&&{invFreq:_},...L&&{norm:L}};for(let[E,C]of n.layers.entries()){let F=`v.blk.${E}.`,R=await b(`${F}ln1`),N,P=async()=>{let D=await b(`${F}ln2`);if(r){let B=Bs([await y(`${F}ffn_gate`),await y(`${F}ffn_up`)]);return{norm2:D,fc1:B,fc2:await y(`${F}ffn_down`)}}let M=await y(`${F}ffn_up`),I=await y(`${F}ffn_down`);return M.m.K===S?{norm2:D,fc1:M,fc2:I}:{norm2:D,fc1:I,fc2:M}};if(C==="conv"){let D=await y(`${F}conv2d_in_proj`),M=await y(`${F}conv2d_out_proj`),I=await x(`${F}conv2d_spatial.weight`);if(I.info.dims.join()!==`3,3,1,${S}`)throw new Error(`GGUF: ${I.info.name} is [${I.info.dims}], expected a 3 \xD7 3 depthwise kernel`);N={type:"conv",norm1:R,inProj:D,kernel:Go(I.info,I.bytes),outProj:M,...await P()}}else{let D=[];for(let X of s.qkv)D.push(await y(F+X));let M=Bs(D),I=await y(`${F}attn_out`),B=r?await k(`${F}attn_q_norm.weight`):void 0,K=r?await k(`${F}attn_k_norm.weight`):void 0;N={type:"attention",norm1:R,qkv:M,...B&&{qNorm:B},...K&&{kNorm:K},proj:I,...await P()}}yield{kind:"block",index:E,value:N}}yield{kind:"merger",norm:await b(g),linear1:await y(w),linear2:await y(v)}}var jo="webgl-models",M2=6,fh=t=>t.replace(/[^\w.@-]+/g,"_"),Di=t=>[...new TextEncoder().encode(t)].map(e=>/[A-Za-z0-9-]/.test(String.fromCharCode(e))?String.fromCharCode(e):`_${e.toString(16).padStart(2,"0")}`).join(""),Gd,F2=t=>(Gd??=new Set(Object.values(Io).flatMap(e=>{let n=e;return[...n.files.kind==="gguf"?[n.files.model]:[n.files.graph,n.files.data,...n.files.moreData??[],n.files.config],n.tokenizer.tokenizer,n.tokenizer.config,...n.tokenizer.chatTemplate?[n.tokenizer.chatTemplate]:[]]}).map(e=>`${e.repo}
${e.path}`)),Gd.has(`${t.repo}
${t.path}`)),Wo=t=>F2(t)?fh(`${t.repo}@main/${t.path}`):`${Di(t.repo)}@main~${Di(t.path)}`,jd=t=>`${Wo(t)}.done`,lh=t=>`${Wo(t)}.etag`;async function qn(){return(await navigator.storage.getDirectory()).getDirectoryHandle(jo,{create:!0})}async function Pn(t){try{let e=await qn();await e.getFileHandle(jd(t));let n=await e.getFileHandle(Wo(t));return qr(await n.getFile(),n,[jo])}catch{return null}}var Ud="manifest~",Ho=t=>`${Ud}${Di(t)}.json`;function Wd(t,e){let n=t,i=s=>!!s&&typeof s.repo=="string"&&typeof s.path=="string";return!!n&&typeof n=="object"&&typeof n.name=="string"&&(e===void 0||n.name===e)&&(n.files?.kind==="gguf"?i(n.files.model):n.files?.kind==="onnx"&&i(n.files.graph)&&i(n.files.data)&&i(n.files.config))&&i(n.tokenizer?.tokenizer)&&i(n.tokenizer?.config)&&!!n.supports}var Hd=t=>{let e=t.reasoning?.levels;return!!e&&(e.off==="false"||e.high==="true")};function Qd(t){if(!("sampling"in t))return t;let{sampling:e,...n}=t;if(n.files.kind!=="onnx"||n.files.generation)return n;let{config:i}=n.files,s={repo:i.repo,path:i.path.replace(/[^/]*$/,"generation_config.json")};return{...n,files:{...n.files,generation:s}}}async function Vd(t){try{let e=await(await(await(await qn()).getFileHandle(Ho(t))).getFile()).text(),n=JSON.parse(e);if(!Wd(n,t))return;if(Hd(n)){await Xd(t);return}return Qd(n)}catch{return}}async function A3(){let t=[];try{let e=await qn();for await(let n of e.keys())if(n.startsWith(Ud))try{let i=JSON.parse(await(await(await e.getFileHandle(n)).getFile()).text());if(!Wd(i)||Ho(i.name)!==n)continue;Hd(i)?await Xd(i.name):t.push(Qd(i))}catch{}}catch{}return t}async function Qo(t){if(!Lo(t.name))try{await im(await qn(),Ho(t.name),JSON.stringify(t))}catch{}}async function Xd(t){try{await(await qn()).removeEntry(Ho(t))}catch{}}var Yd="gpu-notes.json";async function Jd(){try{let t=await(await(await qn()).getFileHandle(Yd)).getFile();return JSON.parse(await t.text())}catch{return{}}}function Zd(t,e,n,i){return Object.entries(t).find(([s,r])=>s.startsWith(e)&&s.endsWith(`.${n}`)&&r?.calibrated===!0&&r.tuned&&r.selfCheck>=0&&r.selfCheck<=i)?.[1]}function em(t,e,n,i,s){return Object.entries(t).find(([r,o])=>r.startsWith(e)&&r.endsWith(n)&&o?.shape===i&&o.calibrated===!0&&o.tuned&&o.selfCheck>=0&&o.selfCheck<=s)?.[1]}function tm(t,e,n,i,s){let r;for(let[o,a]of Object.entries(t))!o.startsWith(`${e}|`)||!o.includes(`|${n}|${i}|`)||a?.calibrated!==!0||!a.tuned||!(a.selfCheck>=0&&a.selfCheck<=s)||(!r||(a.at??0)>(r.at??0))&&(r=a);return r}var hh=Promise.resolve();function ph(t,e){return hh=hh.then(()=>R2(t,e)),hh}async function R2(t,e){try{let n=await(await qn()).getFileHandle(Yd,{create:!0}),i=await Uo(n,void 0,1);try{let s=new Uint8Array(i.getSize());i.read(s,{at:0});let r={};try{s.byteLength&&(r=JSON.parse(new TextDecoder().decode(s)))}catch{}let o=t.slice(0,t.lastIndexOf("|")+1);for(let u of Object.keys(r))u.startsWith(o)&&delete r[u];r[t]=e;let a=new TextEncoder().encode(JSON.stringify(r));i.truncate(0),i.write(a,{at:0}),i.flush()}finally{i.close()}}catch{}}var Vo=t=>!!t&&typeof t=="object"&&t.name==="QuotaExceededError",nm=(t,e)=>new Promise((n,i)=>{let s=()=>{clearTimeout(r),i(e?.reason)},r=setTimeout(()=>{e?.removeEventListener("abort",s),n()},t);e?.addEventListener("abort",s,{once:!0})});async function Uo(t,e,n=10){for(let i=0;;i++)try{return await t.createSyncAccessHandle()}catch(s){if(e?.aborted||i>=n)throw s;await nm(250*(i+1),e)}}async function C2(t,e){try{return await(await(await t.getFileHandle(e)).getFile()).text()}catch{return""}}async function im(t,e,n,i){let s=await Uo(await t.getFileHandle(e,{create:!0}),i);try{s.truncate(0),s.write(new TextEncoder().encode(n),{at:0}),s.flush()}finally{s.close()}}function P2(t,e){let n=t.replace(/\.(done|etag)$/,""),i=fh(`${e.repo}@`),s=fh(`/${e.path}`);return n.startsWith(i)&&n.endsWith(s)&&/^[0-9a-f]{40}$/.test(n.slice(i.length,n.length-s.length))}async function q2(t,e){let n=[];for await(let i of t.keys())P2(i,e)&&n.push(i);for(let i of n)await t.removeEntry(i).catch(()=>{})}async function Ls(t,e,n){let i=await Pn(t);if(i)return i;let s=await qn(),r=await s.getFileHandle(Wo(t),{create:!0}),o=await Uo(r,n);if(await Pn(t))return o.close(),qr(await r.getFile(),r,[jo]);let a=async()=>{try{return o.getSize()}catch{try{o.close()}catch{}return o=await Uo(r,n),o.getSize()}};try{let u=await a(),c=u>0?await C2(s,lh(t)):"";u>0&&!c&&(o.truncate(0),u=0);let h=0,l=0;for(;;){let p=u;try{let d={};u>0&&(d.Range=`bytes=${u}-`,d["If-Range"]=c);let m=await fetch(Os(t),{signal:n,headers:d,referrerPolicy:"no-referrer"}),g=()=>{if(m.body?.cancel().catch(()=>{}),p===0)throw new Error(`HTTP ${m.status} for ${t.path} without the whole file`);o.truncate(0),u=0,c=""};if(m.status===416&&u>0){let v=/^bytes \*\/(\d+)$/.exec(m.headers.get("Content-Range")??"");if(v&&Number(v[1])===u&&(!h||h===u))break;g();continue}if(!m.ok)throw new Error(`HTTP ${m.status} for ${t.path}`);if(m.status===206){let v=/^bytes (\d+)-\d+\/(\d+)$/.exec(m.headers.get("Content-Range")??"");if(!v||Number(v[1])!==u||h&&Number(v[2])!==h){g();continue}h=Number(v[2])}else u>0&&o.truncate(0),u=0,c=m.headers.get("ETag")??m.headers.get("Last-Modified")??"",await im(s,lh(t),c,n),h=Number(m.headers.get("Content-Length")??0);let w=m.body?.getReader();if(!w)throw new Error("No response body.");try{for(;;){let{done:v,value:x}=await w.read();if(v)break;let k=o.write(x,{at:u});if(u+=k,k!==x.byteLength)throw new DOMException(`There's no room to store ${t.path} past ${u} bytes.`,"QuotaExceededError");e(u,h)}o.flush()}catch(v){throw w.cancel().catch(()=>{}),v}break}catch(d){if(n?.aborted||Vo(d)||(u=await a(),u>0&&!c&&(o.truncate(0),u=0),l=u>p?1:l+1,l>=M2))throw d;await nm(1e3*2**(l-1),n)}}let f=await a();if(h&&f!==h)throw o.truncate(0),new Error(`${t.path} downloaded as ${f} bytes, expected ${h}.`);await s.getFileHandle(jd(t),{create:!0}),await s.removeEntry(lh(t)).catch(()=>{})}finally{try{o.close()}catch{}}return await q2(s,t),qr(await r.getFile(),r,[jo])}var N2="https://huggingface.co",sm=["lfm2","lfm3","qwen35","raon1nano"],Xo=["lfm2","lfm3","qwen3_5","lfm2_vl","lfm3_vl"],O2=["qwen3_5","siglip2_vision_model","lfm3_vl_vision"],Ks={fetch:(t,e)=>fetch(t,e),checkGraph:kd,checkVisionGraph:t=>[...new Set(Ds(t).reads.flatMap(e=>e.tensor.external?[e.tensor.external.location]:[]))],checkProjector:async t=>{await Is(t)}},cm=["preprocessor_config.json","processor_config.json"],B2=["vision_encoder","embed_images"],rm=["_q8","_q8f16","_q4f16","_q4"];async function lm(t,e,n,i){let s=n.vision_config?.model_type;if(!(typeof s!="string"||!O2.includes(s)))return D2(t,e,i)}async function gh(t){try{let e=await t();return{...e&&{vision:e},checked:!0}}catch{return{checked:!1}}}async function D2(t,e,n){let i=e.lastIndexOf("/")+1,s=e.slice(0,i),r=/(_[a-z0-9]+)?\.onnx$/.exec(e.slice(i))?.[1]??"",o=null,a=rm.filter(u=>u.startsWith("_q8"));for(let u of[...new Set([...a,r,...rm])])for(let c of B2){let h=`${s}${c}${u}.onnx`;if(!await n(h))continue;if(o===null){o=void 0;for(let d of cm)!o&&await n(d)&&(o=d)}if(!o)return;let l=await vh(t(h));if(!l)continue;let f;try{f=Ks.checkVisionGraph(l)}catch{continue}let p=`${s}${f[0]}`;if(!(f.length!==1||!await n(p)))return{graph:t(h),data:t(p),preprocessor:t(o)}}}var om=["Q8_0","F16","F32"];function hm(t){let e=n=>{let i=n.split("/").pop().replace(/\.gguf$/i,""),s=om.findIndex(r=>new RegExp(`(^|[-_.])${r}$`,"i").test(i));return s<0?om.length:s};return[...t].filter(n=>/(^|\/)mmproj[^/]*\.gguf$/i.test(n)&&!/-\d{5}-of-\d{5}\.gguf$/i.test(n)&&!/(^|[-_.])BF16\.gguf$/i.test(n)).sort((n,i)=>e(n)-e(i)||n.localeCompare(i))}async function I2(t,e,n){let i=cm.find(s=>n.files.has(`${n.prefix}${s}`));if(i)for(let s of hm(e)){let r={repo:t,path:s},o=await zs(r,"HEAD"),a=Number(o?.headers.get("content-length")??Number.NaN);if(!o||!(a>0))continue;let u={size:a,read:async(c,h)=>{let l=await xh(Os(r),r.path,void 0,{Range:`bytes=${c}-${c+h-1}`});if(!l.ok)throw new Je("download-failed",`The server answered ${l.status} for ${r.path}.`);let f=new Uint8Array(await l.arrayBuffer());return f.length===h?f:f.subarray(c,c+h)}};try{await Ks.checkProjector(u)}catch(c){if(c instanceof Je)throw c;continue}return{projector:r,preprocessor:{repo:n.repo,path:`${n.prefix}${i}`}}}}var xt=t=>new Je("model-not-supported",t),wh=/^[\w.-]+\/[\w.-]+$/,fm=/^https?:\/\/\S+\/[^/\s]+\.(?:gguf|onnx)$/i,dh=new Map,N3=t=>typeof t=="string"&&(!!ri(t)||wh.test(t)||fm.test(t));function Gs(t,e){try{Nd(e)}catch(r){return Promise.reject(r)}if(typeof t!="string"||!t)return Promise.reject(new TypeError("model is required."));let n=ri(t);if(n)return Promise.resolve(n);let i=fm.test(t);if(!i&&!wh.test(t))return Promise.reject(xt(`${t} isn't a model webgllm runs: give a catalog model (see models.list()), a Hugging Face repository as owner/name, or a URL to a .gguf or .onnx file.`));let s=dh.get(t);return s||(s=(async()=>{let r=()=>i?X2(t):V2(t),o=await Vd(t);if(!o)return r();let a=o.files.kind==="onnx"?o.visionChecked:o.projectorChecked;if(o.files.vision||a)return o;let u=await r().catch(()=>o);return u!==o&&await Qo(u),u})().then(r=>(Ns(r),r)),dh.set(t,s),s.catch(()=>dh.delete(t))),Od(s,e)}async function xh(t,e,n,i){let s;try{s=await Ks.fetch(t,{referrerPolicy:"no-referrer",...n&&{method:n},...i&&{headers:i}})}catch(r){throw new Je("download-failed",`Couldn't reach Hugging Face for ${e}: ${r instanceof Error?r.message:String(r)}`,{cause:r})}return s}async function pm(t){let e=await xh(`${N2}/api/models/${t}`,t);if(e.status===401||e.status===403||e.status===404)throw xt(`${t} isn't a model webgllm can download: there's no public Hugging Face repository by that name (or it's gated).`);if(!e.ok)throw new Je("download-failed",`Hugging Face answered ${e.status} for ${t}.`);return await e.json()}async function zs(t,e){let n=Os(t),i=await xh(n,n,e);if(i.ok)return i;if(await i.body?.cancel(),i.status!==404)throw new Je("download-failed",`The server answered ${i.status} for ${n}.`)}async function dm(t){return(await zs(t))?.text()}async function vh(t){let e=await zs(t);return e?new Uint8Array(await e.arrayBuffer()):void 0}async function yh(t){let e=await dm(t);if(e!==void 0)try{let n=JSON.parse(e);return typeof n=="object"&&n!==null?n:void 0}catch{return}}var mm=t=>new Set((t.siblings??[]).map(e=>e.rfilename)),am=["Q4_0","Q4_K_S","Q4_K_M","Q8_0","Q4_1","Q5_K_S","Q5_K_M","Q6_K","F16"];function L2(t){let e=[...t].filter(r=>r.toLowerCase().endsWith(".gguf")&&!/mmproj/i.test(r)&&!/-\d{5}-of-\d{5}\.gguf$/i.test(r)),n=(r,o)=>new RegExp(`(^|[-_.])(${o})($|[-_.])`,"i").test(r),i=r=>{let o=r.split("/").pop().replace(/\.gguf$/i,""),a=am.findIndex(u=>n(o,u));return a<0?n(o,"IQ\\d\\w*|Q\\d_K(_[A-Z]+)?|Q\\d_\\d|BF16")?1/0:am.length*2:a*2+(n(o,"QAD")?0:1)+(n(o,"MTP")?.5:0)},s=e.map(r=>({f:r,r:i(r)})).filter(r=>r.r<1/0);return s.sort((r,o)=>r.r-o.r||r.f.localeCompare(o.f)),s[0]?.f}var um=["q4f16","q4"];function gm(t){let e=[...t].filter(s=>/^onnx\/.+\.onnx$/.test(s)),n=s=>/_([a-z0-9]+)\.onnx$/.exec(s)?.[1]??"",i=s=>{let r=um.indexOf(n(s)),o=/^onnx\/(model|decoder|decoder_model_merged)(_[a-z0-9]+)?\.onnx$/.test(s)?0:1;return(r<0?um.length:r)*2+o};return e.sort((s,r)=>i(s)-i(r)||s.localeCompare(r))}async function z2(t,e,n){let i="none under onnx/";for(let s of gm(e)){let r=await vh({repo:t,path:s});if(!r)continue;let o;try{o=Ks.checkGraph(r,n).dataFiles}catch(c){i=`${s}: ${c instanceof Error?c.message:String(c)}`;continue}let a=o.map(c=>`${s.slice(0,s.lastIndexOf("/")+1)}${c}`),u=a.find(c=>!e.has(c));if(!a.length)i=`${s} keeps its weights in the graph itself; webgllm reads them from its data file`;else if(u)i=`${s}'s weights are in ${u}, which the repository doesn't have`;else return{graph:s,data:a}}throw xt(`${t} has no ONNX graph webgllm loads (${i}).`)}var mh=(t,e)=>t.has(`${e}tokenizer.json`)&&t.has(`${e}tokenizer_config.json`);async function K2(t,e,n,i){if(mh(n,""))return{repo:t,prefix:"",files:n};let s=new Set(i.split("/").pop().toLowerCase().split(/[-_.]/));for(let a of n){let u=/^([^/]+)\/tokenizer\.json$/.exec(a)?.[1];if(u&&s.has(u.toLowerCase())&&mh(n,`${u}/`))return{repo:t,prefix:`${u}/`,files:n}}let r=e.cardData?.base_model,o=Array.isArray(r)?r[0]:r;if(typeof o=="string"&&wh.test(o)){let a=mm(await pm(o));if(mh(a,""))return{repo:o,prefix:"",files:a}}throw xt(`${t} has no tokenizer webgllm can read: no tokenizer.json and tokenizer_config.json in it or in its base model's repository.`)}var G2=t=>new RegExp(`(^|[^a-z])(${t})($|[^a-z])`,"i");function j2(t){let e=t.lastIndexOf("add_generation_prompt");if(e<0)return!1;let n=t.slice(e);for(let i=n.indexOf("<think>");i>=0;i=n.indexOf("<think>",i+1))if(!n.slice(i+7).replace(/^(\\n|\s)*/,"").startsWith("</think>"))return!0;return!1}function U2(t,e){if(/\benable_thinking\b/.test(t))return{levels:{off:"none",high:"high"},budget:!0};if(j2(t)||e.some(n=>G2("thinking|reasoning").test(n)))return{levels:{high:"high"},budget:!0}}function W2(t){return t.includes("<tool_call>")?/\bmessage\.thinking\b|message\[["']thinking["']\]/.test(t)?"lfm3":"qwen3.5":"lfm2"}function H2(t,e){let n=/(?:^|[-_])(\d+(?:\.\d+)?)([bm])(?=$|[-_])/i.exec(t.split("/").pop()??"");return n?`${n[1]}${n[2].toLowerCase()}`:e?e<1e9?`${Math.round(e/1e6)}m`:`${Number((e/1e9).toFixed(1))}b`:""}async function Q2(t){if(t.chatTemplate){let i=await dm(t.chatTemplate);if(i!==void 0)return{template:i,tokenizer:t}}let{chatTemplate:e,...n}=t;return{template:zo(await yh(t.config)),tokenizer:n}}async function V2(t){let e=await pm(t),n=mm(e),i=L2(n),s,r=!0,o;if(i){let p=e.gguf?.architecture;if(p&&!sm.includes(p))throw xt(`${t} is a "${p}" model; webgllm runs ${sm.join(", ")} GGUFs.`);s={kind:"gguf",model:{repo:t,path:i}},o=i}else{let p=n.has("config.json")&&gm(n).length?await yh({repo:t,path:"config.json"}):void 0;if(!p)throw xt(`${t} has no weights webgllm loads: no GGUF file of a type it reads (Q4_0, Q4_K, Q8_0, Q4_1, Q5_K, Q6_K, F16), and no ONNX graph under onnx/ with a config.json.`);let d=e.config?.model_type??p.model_type;if(typeof d!="string"||!Xo.includes(d))throw xt(`${t} is a "${String(d)}" model; webgllm runs ${Xo.join(", ")} ONNX models.`);let m=await z2(t,n,p),g=await gh(()=>lm(w=>({repo:t,path:w}),m.graph,p,w=>n.has(w)));r=g.checked,s={kind:"onnx",graph:{repo:t,path:m.graph},data:{repo:t,path:m.data[0]},...m.data.length>1&&{moreData:m.data.slice(1).map(w=>({repo:t,path:w}))},config:{repo:t,path:"config.json"},...g.vision&&{vision:g.vision}},o=m.graph}let a=await K2(t,e,n,o),u=!0;if(s.kind==="gguf"&&hm(n).length){let p=await gh(()=>I2(t,n,a));u=p.checked,p.vision&&(s={...s,vision:p.vision})}let c=p=>({repo:a.repo,path:`${a.prefix}${p}`}),h={tokenizer:c("tokenizer.json"),config:c("tokenizer_config.json"),...a.files.has(`${a.prefix}chat_template.jinja`)&&{chatTemplate:c("chat_template.jinja")}},l=n.has("generation_config.json")?{repo:t,path:"generation_config.json"}:a.files.has(`${a.prefix}generation_config.json`)?c("generation_config.json"):void 0;s.kind==="onnx"&&l&&(s={...s,generation:l});let f=e.cardData?.base_model;return wm({visionChecked:r,projectorChecked:u,name:t,weights:s,listed:h,labels:[t,...Array.isArray(f)?f:f?[f]:[],...e.tags??[]],parameters:e.gguf?.total??e.safetensors?.total})}async function X2(t){let e=t.lastIndexOf("/"),n=t.slice(e+1),i=o=>({repo:t.slice(0,e),path:o}),s,r=!0;if(/\.gguf$/i.test(n))s={kind:"gguf",model:i(n)};else{let o=await yh(i("config.json"));if(!o)throw xt(`${t} has no config.json beside it.`);let a=o.model_type;if(typeof a!="string"||!Xo.includes(a))throw xt(`${t} is a "${String(a)}" model; webgllm runs ${Xo.join(", ")} ONNX models.`);let u=await vh(i(n));if(!u)throw xt(`${t} isn't there.`);let c;try{c=Ks.checkGraph(u,o).dataFiles}catch(f){throw xt(`${t} isn't a graph webgllm loads: ${f instanceof Error?f.message:String(f)}`)}if(!c.length)throw xt(`${t} keeps its weights in the graph itself; webgllm reads them from its data file.`);let h=await gh(()=>lm(i,n,o,async f=>await zs(i(f),"HEAD")!==void 0));r=h.checked;let l=await zs(i("generation_config.json"),"HEAD")!==void 0;s={kind:"onnx",graph:i(n),data:i(c[0]),...c.length>1&&{moreData:c.slice(1).map(i)},config:i("config.json"),...l&&{generation:i("generation_config.json")},...h.vision&&{vision:h.vision}}}return wm({visionChecked:r,projectorChecked:!0,name:t,weights:s,listed:{tokenizer:i("tokenizer.json"),config:i("tokenizer_config.json"),chatTemplate:i("chat_template.jinja")},labels:[t],parameters:void 0})}async function wm(t){let{template:e,tokenizer:n}=await Q2(t.listed);if(e===void 0)throw xt(`${t.name} has no chat template (chat_template.jinja or tokenizer_config.json's).`);let i=U2(e,t.labels),r=[.../\btools\b/.test(e)?["tools"]:[],...i?["thinking"]:[]];return{name:t.name,format:t.weights.kind,files:t.weights,tokenizer:n,supports:{input:qo(t.weights),output:["text"],capabilities:r},size:H2(t.name,t.parameters),...i&&{reasoning:i},toolFormat:W2(e),...t.weights.kind==="onnx"?{visionChecked:t.visionChecked}:{projectorChecked:t.projectorChecked}}}function js(t,e){let n=0;for(;n<t.length&&n<e.length&&t[n]===e[n];)n++;return n}var xm=new WeakMap;function bm(t,e,n,i,s){if(n!=="system"&&n!=="user")return 0;let r=xm.get(t);r||(r=new Map,xm.set(t,r));let o=JSON.stringify({role:n,thinking:i,variables:s}),a=r.get(o);if(!a){let u=c=>[{role:n,content:c},...n==="system"?[{role:"user",content:"Z"}]:[]];try{let c={...s,addGenerationPrompt:!1,...i!==void 0&&{enableThinking:i}},h=t.encodeChat(u("A"),c),l=t.encodeChat(u("B"),c);a=h.slice(0,js(h,l))}catch{a=[]}r.set(o,a)}return js(a,e)}var vm=new WeakMap,ym=new WeakMap;function km(t,e,n,i,s,r){let o=n.findIndex(l=>l.role!=="system"),a=o<0?n:n.slice(0,o);if(!a.length&&!s?.length)return;let u=JSON.stringify({system:a,thinking:i,tools:s,variables:r}),c=ym.get(t);if(!c||c.key!==u){let l={...r,addGenerationPrompt:!1,...s?.length&&{tools:s},...i!==void 0&&{enableThinking:i}},f;try{f=t.encodeChat(a,l)}catch{try{let p=t.encodeChat([...a,{role:"user",content:"A"}],l),d=t.encodeChat([...a,{role:"user",content:"B"}],l);f=p.slice(0,js(p,d))}catch{f=[]}}c={key:u,tokens:f},ym.set(t,c)}let h=Math.min(js(c.tokens,e),e.length-1);return h>0?h:void 0}function Y2(t,e,n,i){let s=JSON.stringify({thinking:e,tools:n,variables:i}),r=vm.get(t);if(r?.key===s)return r.tail;let o={...i,addGenerationPrompt:!0,...n?.length&&{tools:n},...e!==void 0&&{enableThinking:e}},a=[{role:"user",content:"Hi."}],u=t.encodeChat(a,o),c=t.encodeChat([...a,{role:"assistant",content:"Hello."},{role:"user",content:"Thanks."}],o),h=u.length-js(u,c);return vm.set(t,{key:s,tail:h}),h}function _m(t,e,n,i,s,r){if(n[n.length-1]?.role!=="user")return;let o=Y2(t,i,s,r);if(o<=0)return e.length;let a=t.specialTokens.imStart,u=e.length-o;for(let c=e.length-1;c>=Math.max(0,u-8);c--)if(e[c]===a&&c<=u)return c;return u}function J2(t,e,n,i,s,r=!1){let o=i!==void 0&&i>n&&i<e,a=o&&!r?[...t(i-n),...t(e-i)]:t(e-n),u=[],c=n;for(let h of a){let l=c;c+=h;let f=o&&r&&i>l&&i<c?i-l:void 0;u.push({size:h,snapshot:c===i?"anchor":s?null:c===e?"end":"batch",...f!==void 0&&{saveAt:f}})}return u}function Z2(t,e,n,i,s,r,o){let a=J2(t,e,n,i,s,r),u=n,c;for(let h of a)u+=h.size,o!==void 0&&u<=o&&(c=u);return u=n,a.map(h=>{u+=h.size;let l=u===c;return{...h,snapshot:l&&h.snapshot!=="anchor"?"prefix":h.snapshot,...l&&h.snapshot==="anchor"&&{prefix:!0}}})}async function $m(t,e,n,i,s={}){if(s.stop?.())return 0;let r=t.snapshotLimit<4;s.checkpoints!==!1&&t.snapshotLimit>=2&&n>0&&n<e.length&&s.prefix===n&&t.snapshotPosition("prefix")!==n&&t.snapshot(void 0,"prefix");let o=0,a=n,u=s.checkpoints===!1?t.batchSizes(e.length-n).map(c=>({size:c,snapshot:null})):Z2(c=>t.batchSizes(c),e.length,n,s.anchor,r,t.canSaveInside,t.snapshotLimit>=2?s.prefix:void 0);for(let{size:c,snapshot:h,saveAt:l,prefix:f}of u){if(s.stop?.())break;let p=e.slice(a,a+c);a+=c;let d=s.checkpoints===!1||t.snapshotLimit<2?void 0:s.observedPrefix,m=d!==void 0&&d>a-c&&d<a?d-(a-c):void 0;o=await t.forwardHidden(p,{...l!==void 0&&{saveAt:l},...m!==void 0&&{prefixAt:m}}),i.push(...s.keys?s.keys.slice(a-c,a):p);let g=a===e.length?o:void 0;if(h==="prefix"?t.snapshot(g,"prefix"):h==="anchor"?t.snapshot(g,!0):h&&t.snapshot(g),(f||s.checkpoints!==!1&&s.observedPrefix===a&&t.snapshotLimit>=2)&&t.snapshot(g,"prefix"),s.stop?.())break}return o}var ai="webgllm";function Sm(t,e,n=1,i=32){let s=t.length;if(e<=0||s<2)return[];let r=t[s-1],o=0,a=-1;for(let h=s-1;h>=1;h--){if(t[h-1]!==r)continue;let l=1;for(;l<i&&h-1-l>=0&&t[h-1-l]===t[s-1-l];)l++;if(l>o&&(o=l,a=h,l===i))break}if(o<Math.max(1,n))return[];let u=Math.min(e,2**Math.min(o-1,30)),c=[];for(let h=a;h<s&&c.length<u;h++)c.push(t[h]);return c}function bh(t){return{single:null,batch:new Array(t+1).fill(null)}}var Yo=class{max;prior;priorWeight;decay;timeDecay;times;kept;checked;shadow=null;startAfter=2;constructor(e,n=.5,i=.5,s=.95,r=.8,o=bh(e)){this.max=e,this.prior=n,this.priorWeight=i,this.decay=s,this.timeDecay=r,this.times=o,this.kept=new Array(e+1).fill(0),this.checked=new Array(e+1).fill(0)}rate(e){let n=e===1?this.prior:this.rate(e-1);return(this.kept[e]+n*this.priorWeight)/(this.checked[e]+this.priorWeight)}batchMs(e){let n=this.times.batch[e];if(n!==null)return n;let i=e-1;for(;i>=1&&this.times.batch[i]===null;)i--;let s=e+1;for(;s<=this.max&&this.times.batch[s]===null;)s++;let r=i>=1?this.times.batch[i]:null,o=s<=this.max?this.times.batch[s]:null;if(r!==null&&o!==null)return r+(o-r)*(e-i)/(s-i);if(r!==null){let a=i-1;for(;a>=1&&this.times.batch[a]===null;)a--;let u=a>=1?this.times.batch[a]:null,c=u!==null?(r-u)/(i-a):0;return r+Math.max(.03*r,c)*(e-i)}return o!==null?o*(1+.03*(e-s)):this.times.single??0}choose(e){let n=this.peek(e);return this.shadow=e.length>n?{drafts:e.slice(0,this.max),at:0,from:n}:null,n}peek(e){let n=Math.min(e.length,this.max);if(n===0||this.times.single===null)return 0;let i=this.times.samples??0,s=i===1&&(this.times.batch[1]??1/0)<=1.5*this.times.single;if(i<2&&!s)return this.kept[1]<this.startAfter-.5?0:1;let o=this.times.batch.filter(l=>l!==null).length<2?Math.min(n,3):n,a=0,u=1/this.times.single,c=1,h=1;for(let l=1;l<=o;l++){h*=this.rate(l),c+=h;let f=this.batchMs(l),p=f>0?c/f:1/0;p>u&&(a=l,u=p)}return a}watch(e){!this.shadow&&e.length&&(this.shadow={drafts:e.slice(0,this.max),at:0,from:0})}drawn(e){let n=this.shadow;if(!n)return;let i=n.at+1,s=n.drafts[n.at]===e;n.at>=n.from&&this.outcome(i,s),n.at++,(!s||n.at>=n.drafts.length)&&(this.shadow=null)}checkedBatch(e,n,i,s=e,r=!1){for(let u=1;u<=Math.min(s,n+1);u++)this.outcome(u,u<=n);if(r)return;let o=this.times.samples??0;this.times.samples=o+1;let a=this.times.batch[e];this.times.batch[e]=a===null?Math.min(i,3*this.batchMs(e)||i):o===1?Math.min(a,i):this.timeDecay*a+(1-this.timeDecay)*Math.min(i,3*a)}alone(e){this.times.single=this.times.single===null?e:this.timeDecay*this.times.single+(1-this.timeDecay)*Math.min(e,3*this.times.single)}outcome(e,n){this.kept[e]=this.decay*this.kept[e]+(n?1:0),this.checked[e]=this.decay*this.checked[e]+1}};var _h={temperature:.8,top_k:40,top_p:.95,min_p:.05,repetition_penalty:1,presence_penalty:0,frequency_penalty:0,repeat_last_n:64};function $h({temperature:t,top_k:e,repetition_penalty:n,top_p:i,min_p:s,presence_penalty:r,frequency_penalty:o,repeat_last_n:a}){let u=new Fi(a);return{see(c,h=!1){u.push(c,h)},distribution(c,h=!0){if(h&&(n!==1||r!==0||o!==0))for(let[x,k]of u.counted()){if(x<0||x>=c.length)continue;let y=c[x];n!==1&&(c[x]=y<0?y*n:y/n),c[x]-=k*o+r}let l=Math.max(1,Math.min(e>0?e:c.length,c.length)),f,p;if(l>=c.length){f=new Int32Array(l);for(let x=0;x<l;x++)f[x]=x;p=c.slice()}else{f=new Int32Array(l),p=new Float32Array(l).fill(-1/0);let x=new Int32Array(l);for(let k=0;k<l;k++)x[k]=k;for(let k=0;k<c.length;k++){let y=c[k],b=x[0];if(!(y>p[b]))continue;p[b]=y,f[b]=k;let S=0;for(;;){let $=2*S+1;if($>=l)break;let T=$+1;if(T<l&&Am(p,x[T],x[$])&&($=T),!Am(p,x[$],b))break;x[S]=x[$],S=$}x[S]=b}}let d=0;for(let x=1;x<l;x++)p[x]>p[d]&&(d=x);if(t<=0)return{ids:Int32Array.of(f[d]),p:Float32Array.of(1)};let m=p[d],g=new Float32Array(l),w=0;for(let x=0;x<l;x++)g[x]=Math.exp(p[x]-m),w+=g[x];if(i<1){let x=eb(g),k=0,y=!1;for(let b=0;b<x.length;b++){let S=x[b];y?g[S]=0:(k+=g[S]/w,y=k>=i)}}if(s>0)for(let x=0;x<l;x++)g[x]<s&&(g[x]=0);let v=0;for(let x=0;x<l;x++)p[x]=g[x]>0?Math.exp((p[x]-m)/t):0,v+=p[x];for(let x=0;x<l;x++)p[x]/=v;return{ids:f,p}},sample(c,h=Math.random){return Ii(this.distribution(c),h)}}}var Am=(t,e,n)=>t[e]<t[n]||t[e]===t[n]&&e<n;function eb(t){let e=t.length,n=new Uint32Array(t.buffer,t.byteOffset,e),i=new Int32Array(e),s=new Uint32Array(e),r=0;for(let c=0;c<e;c++)t[c]>0&&(i[r]=c,s[r++]=2147483647-n[c]);let o=new Int32Array(r),a=new Uint32Array(r),u=new Int32Array(2048);for(let c=0;c<32;c+=11){u.fill(0);for(let h=0;h<r;h++)u[s[h]>>>c&2047]++;for(let h=0,l=0;h<2048;h++){let f=u[h];u[h]=l,l+=f}for(let h=0;h<r;h++){let l=u[s[h]>>>c&2047]++;o[l]=i[h],a[l]=s[h]}[i,o]=[o,i],[s,a]=[a,s]}return i.subarray(0,r)}function Sh(t,e,n){let i=0;for(let o=0;o<t.ids.length;o++)t.p[o]>0&&!n(t.ids[o])&&(i+=t.p[o]);if(i===0)return t;let s=new Map;for(let o=0;o<t.ids.length;o++){let a=t.ids[o];t.p[o]>0&&n(a)&&s.set(a,t.p[o])}let r=e();for(let o=0;o<r.ids.length;o++){let a=r.ids[o];r.p[o]>0&&n(a)&&s.set(a,(s.get(a)??0)+i*r.p[o])}return{ids:Int32Array.from(s.keys()),p:Float32Array.from(s.values())}}function Ii(t,e=Math.random){let n=e(),i=0;for(let s=0;s<t.p.length;s++)if(t.p[s]>t.p[i]&&(i=s),n-=t.p[s],n<=0&&t.p[s]>0)return t.ids[s];return t.ids[i]}function Em(t,e,n=Math.random){let i=-1;for(let a=0;a<t.ids.length;a++)t.ids[a]===e&&(i=a);let s=i<0?0:t.p[i];if(s>=1||s>0&&n()<s)return{kept:!0};if(i<0)return{kept:!1,token:Ii(t,n)};let r=t.p.slice();r[i]=0;let o=1-s;for(let a=0;a<r.length;a++)r[a]/=o;return{kept:!1,token:Ii({ids:t.ids,p:r},n)}}function Ah(t,e){let n=t.ids.length,i=!0;for(let a=1;a<n&&i;a++)i=t.ids[a]>t.ids[a-1];let s=i?null:Array.from({length:n},(a,u)=>u).sort((a,u)=>t.ids[a]-t.ids[u]),r=e,o=s?s[0]:0;for(let a=0;a<n;a++){let u=s?s[a]:a;if(t.p[u]>t.p[o]&&(o=u),r-=t.p[u],r<0&&t.p[u]>0)return t.ids[u]}return t.ids[o]}function Tm(t,e,n){let i=Ah(t,n);return i===e?{kept:!0}:{kept:!1,token:i}}function Mm(t,e,n){let i=t.slice(),s=-1/0;for(let c=0;c<i.length;c++)i[c]>s&&(s=i[c]);let r=0;for(let c=0;c<i.length;c++)r+=Math.exp(i[c]-s);let o=s+Math.log(r),a=[];for(let c=0;c<i.length&&e>0;c++){let h=i[c];if(!(h>-1/0)||a.length===e&&!(h>i[a[e-1]]))continue;let l=a.length;for(;l>0&&h>i[a[l-1]];)l--;a.splice(l,0,c),a.length>e&&a.pop()}let u=a.map(c=>n(c,i[c]-o));return c=>({...n(c,i[c]-o),top_logprobs:u})}var tb=[["general.sampling.top_k","top_k",!0],["general.sampling.top_p","top_p",!1],["general.sampling.min_p","min_p",!1],["general.sampling.temp","temperature",!1],["general.sampling.penalty_last_n","repeat_last_n",!0],["general.sampling.penalty_repeat","repetition_penalty",!1]];function nb(t){if(typeof t=="number")return Number.isInteger(t)?String(t):t.toFixed(6);if(typeof t=="string")return t}function Eh(t){let e={};for(let[n,i,s]of tb){let r=nb(t.get(n));if(r===void 0)continue;let o=s?Number.parseInt(r,10):Number.parseFloat(r);Number.isNaN(o)||(e[i]=o)}return e}function ib(t){let e=new Map;if(!t)return e;let n=[["general.sampling.top_k",t.top_k,!0],["general.sampling.top_p",t.top_p,!1],["general.sampling.min_p",t.min_p,!1],["general.sampling.temp",t.temperature,!1],["general.sampling.penalty_last_n",t.penalty_last_n,!0],["general.sampling.penalty_repeat",t.penalty_repeat??t.repetition_penalty,!1]];for(let[i,s,r]of n)typeof s!="number"||!Number.isFinite(s)||(r?Number.isInteger(s)&&e.set(i,s):e.set(i,Math.fround(s)));return e}var Fm=t=>Eh(ib(t));function Jo(...t){let e={..._h};for(let n of t)if(n)for(let i of Object.keys(_h)){let s=n[i];s!==void 0&&(e[i]=s)}return e}var sb=Object.defineProperty,rb=(t,e,n)=>e in t?sb(t,e,{enumerable:!0,configurable:!0,writable:!0,value:n}):t[e]=n,ob=(t,e,n)=>(rb(t,typeof e!="symbol"?e+"":e,n),n),U=Object.freeze({Text:"Text",NumericLiteral:"NumericLiteral",StringLiteral:"StringLiteral",Identifier:"Identifier",Equals:"Equals",OpenParen:"OpenParen",CloseParen:"CloseParen",OpenStatement:"OpenStatement",CloseStatement:"CloseStatement",OpenExpression:"OpenExpression",CloseExpression:"CloseExpression",OpenSquareBracket:"OpenSquareBracket",CloseSquareBracket:"CloseSquareBracket",OpenCurlyBracket:"OpenCurlyBracket",CloseCurlyBracket:"CloseCurlyBracket",Comma:"Comma",Dot:"Dot",Colon:"Colon",Pipe:"Pipe",CallOperator:"CallOperator",AdditiveBinaryOperator:"AdditiveBinaryOperator",MultiplicativeBinaryOperator:"MultiplicativeBinaryOperator",ExponentiationBinaryOperator:"ExponentiationBinaryOperator",ComparisonBinaryOperator:"ComparisonBinaryOperator",UnaryOperator:"UnaryOperator",Comment:"Comment"}),Tt=class{constructor(t,e){this.value=t,this.type=e}};function Rm(t){return t>=97&&t<=122||t>=65&&t<=90||t>=48&&t<=57||t===95}function ui(t){return t>=48&&t<=57}function Mh(t){return t<=32?t===32||t>=9&&t<=13:t>127&&(t===160||t===5760||t>=8192&&t<=8202||t===8232||t===8233||t===8239||t===8287||t===12288||t===65279)}var ab=[["{%",U.OpenStatement],["%}",U.CloseStatement],["{{",U.OpenExpression],["}}",U.CloseExpression],["(",U.OpenParen],[")",U.CloseParen],["{",U.OpenCurlyBracket],["}",U.CloseCurlyBracket],["[",U.OpenSquareBracket],["]",U.CloseSquareBracket],[",",U.Comma],[".",U.Dot],[":",U.Colon],["|",U.Pipe],["<=",U.ComparisonBinaryOperator],[">=",U.ComparisonBinaryOperator],["==",U.ComparisonBinaryOperator],["!=",U.ComparisonBinaryOperator],["<",U.ComparisonBinaryOperator],[">",U.ComparisonBinaryOperator],["+",U.AdditiveBinaryOperator],["-",U.AdditiveBinaryOperator],["~",U.AdditiveBinaryOperator],["**",U.ExponentiationBinaryOperator],["*",U.MultiplicativeBinaryOperator],["//",U.MultiplicativeBinaryOperator],["/",U.MultiplicativeBinaryOperator],["%",U.MultiplicativeBinaryOperator],["=",U.Equals]],Wm=[];for(let t of ab)(Wm[t[0].charCodeAt(0)]??=[]).push(t);var ub=new Map([["n",`
`],["t","	"],["r","\r"],["b","\b"],["f","\f"],["v","\v"],["'","'"],['"','"'],["\\","\\"]]);function cb(t,e={}){t.endsWith(`
`)&&(t=t.slice(0,-1)),e.lstrip_blocks&&(t=t.replace(/^[ \t]*({[#%-])/gm,"$1")),e.trim_blocks&&(t=t.replace(/([#%-]})\n/g,"$1"));let n="",i=0;for(let s of t.matchAll(/{%(-?)\s*(?:end)?generation\s*(-?)%}(\s*)/gs)){let[r,o,a,u]=s,c=s.index;for(;o&&c>i&&Mh(t.charCodeAt(c-1));)--c;n+=t.slice(i,c)+(a?"":u),i=s.index+r.length}return n+t.slice(i)}function lb(t,e={}){let n=[],i=cb(t,e),s=i.length,r=0,o=0,a=new Map,u=f=>{let p=r;for(;f(i.charCodeAt(r));)if(++r>=s)throw new SyntaxError("Unexpected end of input");return i.slice(p,r)},c=f=>{let p="",d=r;for(;;){if(r>=s)throw new SyntaxError("Unexpected end of input");let m=i[r];if(m===f)break;if(++r,m!=="\\")continue;if(p+=i.slice(d,r-1),r>=s)throw new SyntaxError("Unexpected end of input");let g=i[r++];if(g==="x"||g==="u"){let w=g==="x"?2:4,v=i.slice(r,r+w);if(v.length!==w||/[^0-9a-f]/i.test(v))throw new SyntaxError(`Invalid hexadecimal escape sequence: \\${g}${v}`);p+=String.fromCharCode(parseInt(v,16)),r+=w}else{let w=ub.get(g);if(w===void 0)throw new SyntaxError(`Unexpected escaped character: ${g}`);p+=w}d=r}return p+i.slice(d,r)},h=()=>{let f=n.at(-1);f&&f.type===U.Text&&(f.value=f.value.trimEnd(),f.value===""&&n.pop())},l=()=>{for(;r<s&&Mh(i.charCodeAt(r));)++r};e:for(;r<s;){let f=n.at(-1)?.type;if(f===void 0||f===U.CloseStatement||f===U.CloseExpression||f===U.Comment){let g=r;for(;;){if(g=i.indexOf("{",g),g===-1){g=s;break}let w=i[g+1];if(w==="%"||w==="{"||w==="#")break;++g}if(g>r){n.push(new Tt(i.slice(r,g),U.Text)),r=g;continue}}if(i[r]==="{"){let g=i[r+1];if(g==="#"){r+=2;let w=i[r]==="-";w&&++r;let v=i.indexOf("#}",r);if(v===-1)throw new SyntaxError("Missing end of comment tag");let x=i.slice(r,v),k=x.endsWith("-");k&&(x=x.slice(0,-1)),w&&h(),n.push(new Tt(x,U.Comment)),r=v+2,k&&l();continue}if(i[r+2]==="-"){if(g==="%"){h(),n.push(new Tt("{%",U.OpenStatement)),r+=3;continue}if(g==="{"){h(),n.push(new Tt("{{",U.OpenExpression)),o=0,r+=3;continue}}}u(Mh);let p=i[r];if(p==="-"&&i[r+2]==="}"){let g=i[r+1];if(g==="%"){n.push(new Tt("%}",U.CloseStatement)),r+=3,l();continue}if(g==="}"){n.push(new Tt("}}",U.CloseExpression)),r+=3,l();continue}}if(p==="-"||p==="+"){if(f===U.Text||f===void 0)throw new SyntaxError(`Unexpected character: ${p}`);switch(f){case U.Identifier:case U.NumericLiteral:case U.StringLiteral:case U.CloseParen:case U.CloseSquareBracket:break;default:{++r;let g=u(ui);if(g.length>0&&i[r]==="."&&ui(i.charCodeAt(r+1))){++r;let w=u(ui);g=`${g}.${w}`}n.push(new Tt(`${p}${g}`,g.length>0?U.NumericLiteral:U.UnaryOperator));continue}}}let d=i.charCodeAt(r),m=Wm[d];if(m!==void 0){for(let[g,w]of m)if(!(g==="}}"&&o>0)&&i.startsWith(g,r)){n.push(new Tt(g,w)),w===U.OpenExpression?o=0:w===U.OpenCurlyBracket?++o:w===U.CloseCurlyBracket&&--o,r+=g.length;continue e}}if(p==="'"||p==='"'){++r;let g=c(p);n.push(new Tt(g,U.StringLiteral)),++r;continue}if(ui(d)){let g=u(ui);if(f!==U.Dot&&i[r]==="."&&ui(i.charCodeAt(r+1))){++r;let w=u(ui);g=`${g}.${w}`}n.push(new Tt(g,U.NumericLiteral));continue}if(Rm(d)){let g=u(Rm),w=a.get(g);w===void 0?a.set(g,g):g=w,n.push(new Tt(g,U.Identifier));continue}throw new SyntaxError(`Unexpected character: ${p}`)}return n}var Mt=class{type="Statement"},hb=class extends Mt{constructor(t){super(),this.body=t}type="Program"},fb=class extends Mt{constructor(t,e,n){super(),this.test=t,this.body=e,this.alternate=n}type="If"},pb=class extends Mt{constructor(t,e,n,i){super(),this.loopvar=t,this.iterable=e,this.body=n,this.defaultBlock=i}type="For"},db=class extends Mt{type="Break"},mb=class extends Mt{type="Continue"},gb=class extends Mt{constructor(t,e,n){super(),this.assignee=t,this.value=e,this.body=n}type="Set"},wb=class extends Mt{constructor(t,e,n){super(),this.name=t,this.args=e,this.body=n}type="Macro"},xb=class extends Mt{constructor(t){super(),this.value=t}type="Comment"},ft=class extends Mt{type="Expression"},vb=class extends ft{constructor(t,e,n){super(),this.object=t,this.property=e,this.computed=n}type="MemberExpression"},Cm=class extends ft{constructor(t,e){super(),this.callee=t,this.args=e}type="CallExpression"},Nn=class extends ft{constructor(t){super(),this.value=t}type="Identifier"},Ki=class extends ft{constructor(t){super(),this.value=t}type="Literal"},yb=class extends Ki{type="IntegerLiteral"},bb=class extends Ki{type="FloatLiteral"},Pm=class extends Ki{type="StringLiteral"},kb=class extends Ki{type="ArrayLiteral"},qm=class extends Ki{type="TupleLiteral"},_b=class extends Ki{type="ObjectLiteral"},Li=class extends ft{constructor(t,e,n){super(),this.operator=t,this.left=e,this.right=n}type="BinaryExpression"},$b=class extends ft{constructor(t,e){super(),this.operand=t,this.filter=e}type="FilterExpression"},Sb=class extends Mt{constructor(t,e){super(),this.filter=t,this.body=e}type="FilterStatement"},Ab=class extends ft{constructor(t,e){super(),this.lhs=t,this.test=e}type="SelectExpression"},Eb=class extends ft{constructor(t,e,n){super(),this.operand=t,this.negate=e,this.test=n}type="TestExpression"},Nm=class extends ft{constructor(t,e){super(),this.operator=t,this.argument=e}type="UnaryExpression"},Tb=class extends ft{constructor(t=void 0,e=void 0,n=void 0){super(),this.start=t,this.stop=e,this.step=n}type="SliceExpression"},Th=class extends ft{constructor(t,e){super(),this.key=t,this.value=e}type="KeywordArgumentExpression"},Mb=class extends ft{constructor(t){super(),this.argument=t}type="SpreadExpression"},Fb=class extends ft{constructor(t){super(),this.argument=t}type="KeywordSpreadExpression"},Rb=class extends Mt{constructor(t,e,n){super(),this.call=t,this.callerArgs=e,this.body=n}type="CallStatement"},Cb=class extends ft{constructor(t,e,n){super(),this.condition=t,this.trueExpr=e,this.falseExpr=n}type="Ternary"};function Pb(t){let e=new hb([]),n=0;function i(M,I){let B=t[n++];if(!B||B.type!==M)throw new Error(`Parser Error: ${I}. ${B.type} !== ${M}.`);return B}function s(M){if(!u(M))throw new SyntaxError(`Expected ${M}`);++n}function r(){switch(t[n].type){case U.Comment:return new xb(t[n++].value);case U.Text:return c();case U.OpenStatement:return h();case U.OpenExpression:return l();default:throw new SyntaxError(`Unexpected token type: ${t[n].type}`)}}function o(...M){return n+M.length<=t.length&&M.every((I,B)=>I===t[n+B].type)}function a(...M){return t[n]?.type===U.OpenStatement&&t[n+1]?.type===U.Identifier&&M.includes(t[n+1]?.value)}function u(...M){return n+M.length<=t.length&&M.every((I,B)=>t[n+B].type==="Identifier"&&I===t[n+B].value)}function c(){return new Pm(i(U.Text,"Expected text token").value)}function h(){if(i(U.OpenStatement,"Expected opening statement token"),t[n].type!==U.Identifier)throw new SyntaxError(`Unknown statement, got ${t[n].type}`);let M=t[n].value,I;switch(M){case"set":++n,I=f();break;case"if":++n,I=p(),i(U.OpenStatement,"Expected {% token"),s("endif"),i(U.CloseStatement,"Expected %} token");break;case"macro":++n,I=d(),i(U.OpenStatement,"Expected {% token"),s("endmacro"),i(U.CloseStatement,"Expected %} token");break;case"for":++n,I=g(),i(U.OpenStatement,"Expected {% token"),s("endfor"),i(U.CloseStatement,"Expected %} token");break;case"call":{++n;let B=null;o(U.OpenParen)&&(B=O("parameters"));let K=D();if(K.type!=="Identifier")throw new SyntaxError("Expected identifier following call statement");let X=O("call");i(U.CloseStatement,"Expected closing statement token");let ie=[];for(;!a("endcall");)ie.push(r());i(U.OpenStatement,"Expected '{%'"),s("endcall"),i(U.CloseStatement,"Expected closing statement token");let se=new Cm(K,X);I=new Rb(se,B,ie);break}case"break":++n,i(U.CloseStatement,"Expected closing statement token"),I=new db;break;case"continue":++n,i(U.CloseStatement,"Expected closing statement token"),I=new mb;break;case"filter":{++n;let B=D();B instanceof Nn&&o(U.OpenParen)&&(B=T(B)),i(U.CloseStatement,"Expected closing statement token");let K=[];for(;!a("endfilter");)K.push(r());i(U.OpenStatement,"Expected '{%'"),s("endfilter"),i(U.CloseStatement,"Expected '%}'"),I=new Sb(B,K);break}default:throw new SyntaxError(`Unknown statement type: ${M}`)}return I}function l(){i(U.OpenExpression,"Expected opening expression token");let M=w();return i(U.CloseExpression,"Expected closing expression token"),M}function f(){let M=m(),I=null,B=[];if(o(U.Equals))++n,I=m();else{for(i(U.CloseStatement,"Expected %} token");!a("endset");)B.push(r());i(U.OpenStatement,"Expected {% token"),s("endset")}return i(U.CloseStatement,"Expected closing statement token"),new gb(M,I,B)}function p(){let M=w();i(U.CloseStatement,"Expected closing statement token");let I=[],B=[];for(;!a("elif","else","endif");)I.push(r());if(a("elif")){++n,++n;let K=p();B.push(K)}else if(a("else"))for(++n,++n,i(U.CloseStatement,"Expected closing statement token");!a("endif");)B.push(r());return new fb(M,I,B)}function d(){let M=D();if(M.type!=="Identifier")throw new SyntaxError("Expected identifier following macro statement");let I=O("parameters");i(U.CloseStatement,"Expected closing statement token");let B=[];for(;!a("endmacro");)B.push(r());return new wb(M,I,B)}function m(M=!1){let I=M?D:w,B=[I()],K=o(U.Comma);for(;K&&(++n,B.push(I()),!!o(U.Comma)););return K?new qm(B):B[0]}function g(){let M=m(!0);if(!(M instanceof Nn||M instanceof qm))throw new SyntaxError(`Expected identifier/tuple for the loop variable, got ${M.type} instead`);if(!u("in"))throw new SyntaxError("Expected `in` keyword following loop variable");++n;let I=w();i(U.CloseStatement,"Expected closing statement token");let B=[];for(;!a("endfor","else");)B.push(r());let K=[];if(a("else"))for(++n,++n,i(U.CloseStatement,"Expected closing statement token");!a("endfor");)K.push(r());return new pb(M,I,B,K)}function w(){return v()}function v(){let M=x();if(u("if")){++n;let I=x();if(u("else")){++n;let B=v();return new Cb(I,M,B)}else return new Ab(M,I)}return M}function x(){let M=k();for(;u("or");){let I=t[n];++n;let B=k();M=new Li(I,M,B)}return M}function k(){let M=y();for(;u("and");){let I=t[n];++n;let B=y();M=new Li(I,M,B)}return M}function y(){let M;for(;u("not");){let I=t[n];++n;let B=y();M=new Nm(I,B)}return M??b()}function b(){let M=S();for(;;){let I;if(u("not","in"))I=new Tt("not in",U.Identifier),n+=2;else if(u("in"))I=t[n++];else if(o(U.ComparisonBinaryOperator))I=t[n++];else break;let B=S();M=new Li(I,M,B)}return M}function S(){let M=C();for(;o(U.AdditiveBinaryOperator);){let I=t[n];++n;let B=C();M=new Li(I,M,B)}return M}function $(){let M=E(D());return o(U.OpenParen)?T(M):M}function T(M){let I=new Cm(M,O("call"));return I=E(I),o(U.OpenParen)&&(I=T(I)),I}function O(M){i(U.OpenParen,"Expected opening parenthesis for arguments list");let I=L(M);return i(U.CloseParen,"Expected closing parenthesis for arguments list"),I}function L(M){let I=[],B=new Set,K=!1,X=!1;for(;!o(U.CloseParen);){let ie=o(U.ExponentiationBinaryOperator),se=o(U.MultiplicativeBinaryOperator)&&t[n].value==="*";if(M==="parameters"&&(ie||se))throw new SyntaxError("Argument unpacking is not allowed in parameter declarations");if(ie){if(++n,I.push(new Fb(w())),o(U.Comma)&&++n,!o(U.CloseParen))throw new SyntaxError("Expected closing parenthesis: `**` must be applied to the final argument");break}let G;if(se){if(X)throw new SyntaxError("Only one `*` argument unpacking is allowed");X=!0,++n;let H=w();G=new Mb(H)}else{if(G=w(),o(U.Equals)){if(++n,!(G instanceof Nn))throw new SyntaxError(M==="parameters"?"Expected identifier for parameter declaration":"Expected identifier for keyword argument");let H=w();G=new Th(G,H)}if(M==="parameters"){if(!(G instanceof Nn||G instanceof Th))throw new SyntaxError("Expected identifier for parameter declaration");let H=G instanceof Nn?G.value:G.key.value;if(B.has(H))throw new SyntaxError(`Duplicate parameter name: ${H}`);B.add(H)}if(G instanceof Th)K=!0;else{if(K)throw new SyntaxError(M==="call"?"Positional arguments must come before keyword arguments":"Non-default argument follows default argument");if(X)throw new SyntaxError("Positional arguments must not follow `*` argument unpacking")}}I.push(G),o(U.Comma)&&++n}return I}function _(){let M=[],I=!1;for(;!o(U.CloseSquareBracket);)o(U.Colon)?(M.push(void 0),++n,I=!0):(M.push(w()),o(U.Colon)&&(++n,I=!0));if(M.length===0)throw new SyntaxError("Expected at least one argument for member/slice expression");if(I){if(M.length>3)throw new SyntaxError("Expected 0-3 arguments for slice expression");return new Tb(...M)}return M[0]}function E(M){for(;o(U.Dot)||o(U.OpenSquareBracket);){let I=t[n];++n;let B,K=I.type===U.OpenSquareBracket;if(K)B=_(),i(U.CloseSquareBracket,"Expected closing square bracket");else if(B=D(),B.type!=="Identifier"&&B.type!=="IntegerLiteral")throw new SyntaxError("Expected identifier or integer following dot operator");M=new vb(M,B,K)}return M}function C(){let M=F();for(;o(U.MultiplicativeBinaryOperator);){let I=t[n++],B=F();M=new Li(I,M,B)}return M}function F(){let M=R();for(;o(U.ExponentiationBinaryOperator);){let I=t[n++],B=R();M=new Li(I,M,B)}return M}function R(){let M=N();for(;u("is");){++n;let I=u("not");I&&++n;let B=D();if(!(B instanceof Nn))throw new SyntaxError("Expected identifier for the test");M=new Eb(M,I,B)}return M}function N(){let M=P();for(;o(U.Pipe);){++n;let I=D();if(!(I instanceof Nn))throw new SyntaxError("Expected identifier for the filter");o(U.OpenParen)&&(I=T(I)),M=new $b(M,I)}return M}function P(){let M=t[n];if(M&&(M.type===U.UnaryOperator||M.type===U.AdditiveBinaryOperator)&&(M.value==="-"||M.value==="+")){let I=t[n++],B=P();return new Nm(I,B)}return $()}function D(){let M=t[n++];switch(M.type){case U.NumericLiteral:{let I=M.value;return I.includes(".")?new bb(Number(I)):new yb(Number(I))}case U.StringLiteral:{let I=M.value;for(;o(U.StringLiteral);)I+=t[n++].value;return new Pm(I)}case U.Identifier:return new Nn(M.value);case U.OpenParen:{let I=m();return i(U.CloseParen,"Expected closing parenthesis, got ${tokens[current].type} instead."),I}case U.OpenSquareBracket:{let I=[];for(;!o(U.CloseSquareBracket);)I.push(w()),o(U.Comma)&&++n;return++n,new kb(I)}case U.OpenCurlyBracket:{let I=new Map;for(;!o(U.CloseCurlyBracket);){let B=w();i(U.Colon,"Expected colon between key and value in object literal");let K=w();I.set(B,K),o(U.Comma)&&++n}return++n,new _b(I)}default:throw new SyntaxError(`Unexpected token: ${M.type}`)}}for(;n<t.length;)e.body.push(r());return e}function qb(t,e,n=1){if(e===void 0&&(e=t,t=0),n===0)throw new Error("range() step must not be zero");let i=[];if(n>0)for(let s=t;s<e;s+=n)i.push(s);else for(let s=t;s>e;s+=n)i.push(s);return i}function Om(t,e,n,i=1){let s=Math.sign(i);s>=0?(e=(e??=0)<0?Math.max(t.length+e,0):Math.min(e,t.length),n=(n??=t.length)<0?Math.max(t.length+n,0):Math.min(n,t.length)):(e=(e??=t.length-1)<0?Math.max(t.length+e,-1):Math.min(e,t.length-1),n=(n??=-1)<-1?Math.max(t.length+n,-1):Math.min(n,t.length-1));let r=[];for(let o=e;s*o<s*n;o+=i)r.push(t[o]);return r}function Nb(t){return t.replace(/\b\w/g,e=>e.toUpperCase())}function Ob(t){return Bb(new Date,t)}function Bb(t,e){let n=new Intl.DateTimeFormat(void 0,{month:"long"}),i=new Intl.DateTimeFormat(void 0,{month:"short"}),s=r=>r<10?"0"+r:r.toString();return e.replace(/%[YmdbBHM%]/g,r=>{switch(r){case"%Y":return t.getFullYear().toString();case"%m":return s(t.getMonth()+1);case"%d":return s(t.getDate());case"%b":return i.format(t);case"%B":return n.format(t);case"%H":return s(t.getHours());case"%M":return s(t.getMinutes());case"%%":return"%";default:return r}})}function Db(t){return t.replace(/[.*+?^${}()|[\]\\]/g,"\\$&")}function Ib(t,e,n,i){if(i===0)return t;let s=i==null||i<0?1/0:i,r=e.length===0?new RegExp("(?=)","gu"):new RegExp(Db(e),"gu");return t.replaceAll(r,o=>s>0?(--s,n):o)}var Bm=class extends Error{},Dm=class extends Error{},Lb=new Map,zt=class{get builtins(){return Lb}constructor(t=void 0){this.type="RuntimeValue",this.value=t}__bool__(){return new pe(!!this.value)}toString(){return String(this.value)}},de=class extends zt{constructor(t){super(t),this.type="IntegerValue"}},$e=class extends zt{constructor(t){super(t),this.type="FloatValue"}toString(){return Object.is(this.value,-0)?"-0.0":this.value%1===0?this.value.toFixed(1):this.value.toString()}},ne=class extends zt{_builtins;constructor(t){super(t),this.type="StringValue"}get builtins(){return this._builtins??=new Map([["upper",new qe(()=>new ne(this.value.toUpperCase()))],["lower",new qe(()=>new ne(this.value.toLowerCase()))],["strip",new qe(()=>new ne(this.value.trim()))],["title",new qe(()=>new ne(Nb(this.value)))],["capitalize",new qe(()=>new ne(this.value.charAt(0).toUpperCase()+this.value.slice(1)))],["length",new de(this.value.length)],["rstrip",new qe(()=>new ne(this.value.trimEnd()))],["lstrip",new qe(()=>new ne(this.value.trimStart()))],["startswith",new qe(t=>{if(t.length===0)throw new Error("startswith() requires at least one argument");let e=t[0];if(e instanceof ne)return new pe(this.value.startsWith(e.value));if(e instanceof xe){for(let n of e.value){if(!(n instanceof ne))throw new Error("startswith() tuple elements must be strings");if(this.value.startsWith(n.value))return new pe(!0)}return new pe(!1)}throw new Error("startswith() argument must be a string or tuple of strings")})],["endswith",new qe(t=>{if(t.length===0)throw new Error("endswith() requires at least one argument");let e=t[0];if(e instanceof ne)return new pe(this.value.endsWith(e.value));if(e instanceof xe){for(let n of e.value){if(!(n instanceof ne))throw new Error("endswith() tuple elements must be strings");if(this.value.endsWith(n.value))return new pe(!0)}return new pe(!1)}throw new Error("endswith() argument must be a string or tuple of strings")})],["split",new qe(t=>{let e=t[0]??new Pe;if(!(e instanceof ne||e instanceof Pe))throw new Error("sep argument must be a string or null");let n=t[1]??new de(-1);if(!(n instanceof de))throw new Error("maxsplit argument must be a number");let i=[];if(e instanceof Pe){let s=this.value.trimStart();for(let{0:r,index:o}of s.matchAll(/\S+/g)){if(n.value>=0&&i.length>=n.value&&o!==void 0){i.push(r+s.slice(o+r.length));break}i.push(r)}}else{if(e.value==="")throw new Error("empty separator");i=this.value.split(e.value),n.value>=0&&i.length>n.value&&i.push(i.splice(n.value).join(e.value))}return new xe(i.map(s=>new ne(s)))})],["replace",new qe(t=>{if(t.length<2)throw new Error("replace() requires at least two arguments");let e=t[0],n=t[1];if(!(e instanceof ne&&n instanceof ne))throw new Error("replace() arguments must be strings");let i;if(t.length>2?t[2].type==="KeywordArgumentsValue"?i=t[2].value.get("count")??new Pe:i=t[2]:i=new Pe,!(i instanceof de||i instanceof Pe))throw new Error("replace() count argument must be a number or null");return new ne(Ib(this.value,e.value,n.value,i.value))})]])}},pe=class extends zt{constructor(t){super(t),this.type="BooleanValue"}},zb=/[\x7f-\uffff]/g;function Im(t){return t.replace(zb,e=>"\\u"+e.charCodeAt(0).toString(16).padStart(4,"0"))}function On(t,e={},n=0,i=!0){let{indent:s=null,ensureAscii:r=!1,separators:o=null,sortKeys:a=!1}=e,u,c;switch(o?[u,c]=o:s?(u=",",c=": "):(u=", ",c=": "),t.type){case"NullValue":return"null";case"UndefinedValue":return i?"null":"undefined";case"IntegerValue":case"FloatValue":case"BooleanValue":return JSON.stringify(t.value);case"StringValue":{let h=JSON.stringify(t.value);return r&&(h=Im(h)),h}case"ArrayValue":case"NamespaceValue":case"ObjectValue":{let h=s?" ".repeat(s):"",l=`
`+h.repeat(n),f=l+h;if(t.type==="ArrayValue"){let p=t.value.map(d=>On(d,e,n+1,i));return s&&p.length>0?`[${f}${p.join(`${u}${f}`)}${l}]`:`[${p.join(u)}]`}else{let p=Array.from(t.value.entries());a&&(p=p.sort(([m],[g])=>m.localeCompare(g)));let d=p.map(([m,g])=>{let w=JSON.stringify(m);r&&(w=Im(w));let v=`${w}${c}${On(g,e,n+1,i)}`;return s?`${f}${v}`:v});return s&&d.length>0?`{${d.join(u)}${l}}`:`{${d.join(u)}}`}}default:throw new Error(`Cannot convert to JSON: ${t.type}`)}}var rt=class extends zt{_builtins;constructor(t){super(t),this.type="ObjectValue"}__bool__(){return new pe(this.value.size>0)}get builtins(){return this._builtins??=new Map([["get",new qe(([t,e])=>{if(!(t instanceof ne))throw new Error(`Object key must be a string: got ${t.type}`);return this.value.get(t.value)??e??new Pe})],["items",new qe(()=>this.items())],["keys",new qe(()=>this.keys())],["values",new qe(()=>this.values())],["dictsort",new qe(t=>{let e=new Map,n=t.filter(a=>a instanceof zi?(e=a.value,!1):!0),i=n.at(0)??e.get("case_sensitive")??new pe(!1);if(!(i instanceof pe))throw new Error("case_sensitive must be a boolean");let s=n.at(1)??e.get("by")??new ne("key");if(!(s instanceof ne))throw new Error("by must be a string");if(!["key","value"].includes(s.value))throw new Error("by must be either 'key' or 'value'");let r=n.at(2)??e.get("reverse")??new pe(!1);if(!(r instanceof pe))throw new Error("reverse must be a boolean");let o=Array.from(this.value.entries()).map(([a,u])=>new xe([new ne(a),u])).sort((a,u)=>{let c=s.value==="key"?0:1,h=a.value[c],l=u.value[c],f=Fh(h,l,i.value);return r.value?-f:f});return new xe(o)})]])}items(){return new xe(Array.from(this.value.entries()).map(([t,e])=>new xe([new ne(t),e])))}keys(){return new xe(Array.from(this.value.keys()).map(t=>new ne(t)))}values(){return new xe(Array.from(this.value.values()))}toString(){return On(this,{},0,!1)}},Hm=class extends rt{constructor(t,e,n,i){super(),this.iteration=t,this.length=e,this.previtem=n,this.nextitem=i}createEntries(){let t=this.iteration,e=this.length;return new Map([["index",new de(t+1)],["index0",new de(t)],["revindex",new de(e-t)],["revindex0",new de(e-t-1)],["first",new pe(t===0)],["last",new pe(t===e-1)],["length",new de(e)],["previtem",this.previtem??new Fe],["nextitem",this.nextitem??new Fe]])}};Object.defineProperty(Hm.prototype,"value",{get(){return this.entries??=this.createEntries()},set(t){this.entries=t},configurable:!0});var zi=class extends rt{constructor(t){super(t),this.type="KeywordArgumentsValue"}},Ch=class extends zt{constructor(t){super(t),this.type="NamespaceValue"}toString(){return On(this,{},0,!1)}},xe=class extends zt{_builtins;constructor(t){super(t),this.type="ArrayValue"}get builtins(){return this._builtins??=new Map([["length",new de(this.value.length)]])}__bool__(){return new pe(this.value.length>0)}toString(){return On(this,{},0,!1)}},Lm=class extends xe{constructor(t){super(t),this.type="TupleValue"}},qe=class extends zt{constructor(t){super(t),this.type="FunctionValue"}},Pe=class extends zt{constructor(t){super(t),this.type="NullValue"}},Fe=class extends zt{constructor(t){super(t),this.type="UndefinedValue"}};function Kb(t){let e;if(t instanceof xe?e=t.value:t instanceof ne&&(e=Array.from(t.value,s=>new ne(s))),!e||e.length!==2)throw new Error("namespace expected an object or an iterable of [key, value] pairs");let[n,i]=e;if(!(n instanceof ne))throw new Error("namespace keys must be strings");return[n,i]}function Gb(t){let e=t.slice(),n;if(e.at(-1)instanceof zi&&(n=e.pop()),e.length>1)throw new Error(`namespace expected at most 1 argument, got ${e.length}`);let i=new Map;if(e.length===1){let s=e[0];if(s instanceof rt)for(let[r,o]of s.value)i.set(r,o);else if(s instanceof xe)for(let r of s.value){let[o,a]=Kb(r);i.set(o.value,a)}else throw new Error(`'${s.type}' object is not iterable`)}if(n)for(let[s,r]of n.value)i.set(s,r);return new Ch(i)}var zm=Symbol("callBlockScope"),Qm=class{constructor(t){this.parent=t}variables=new Map().set("namespace",new qe(Gb));tests=Qm.TESTS;set(t,e){return this.declareVariable(t,ea(e))}declareVariable(t,e){if(this.variables.has(t))throw new SyntaxError(`Variable already declared: ${t}`);return this.variables.set(t,e),e}setVariable(t,e){return this.variables.set(t,e),e}resolve(t){if(this.variables.has(t))return this;if(this.parent)return this.parent.resolve(t)}lookupVariable(t){try{return this.resolve(t)?.variables.get(t)??new Fe}catch{return new Fe}}},dn=Qm;ob(dn,"TESTS",new Map([["boolean",t=>t.type==="BooleanValue"],["callable",t=>t instanceof qe],["odd",t=>{if(!(t instanceof de))throw new Error(`cannot odd on ${t.type}`);return t.value%2!==0}],["even",t=>{if(!(t instanceof de))throw new Error(`cannot even on ${t.type}`);return t.value%2===0}],["false",t=>t.type==="BooleanValue"&&!t.value],["true",t=>t.type==="BooleanValue"&&t.value],["none",t=>t.type==="NullValue"],["string",t=>t.type==="StringValue"],["number",t=>t instanceof de||t instanceof $e],["integer",t=>t instanceof de],["iterable",t=>t.type==="ArrayValue"||t.type==="StringValue"],["mapping",t=>t instanceof rt],["sequence",t=>t instanceof xe||t instanceof rt||t instanceof ne],["lower",t=>{let e=t.value;return t.type==="StringValue"&&e===e.toLowerCase()}],["upper",t=>{let e=t.value;return t.type==="StringValue"&&e===e.toUpperCase()}],["none",t=>t.type==="NullValue"],["defined",t=>t.type!=="UndefinedValue"],["undefined",t=>t.type==="UndefinedValue"],["equalto",(t,e)=>t.value===e.value],["eq",(t,e)=>t.value===e.value]]));function jb(t){t.set("false",!1),t.set("true",!0),t.set("none",null),t.set("raise_exception",e=>{throw new Error(e)}),t.set("range",qb),t.set("strftime_now",Ob),t.set("True",!0),t.set("False",!1),t.set("None",null)}function Zo(t){return t instanceof rt||t instanceof Ch}function ta(t){return t instanceof de||t instanceof $e||t instanceof pe}function na(t){return t instanceof pe?Number(t.value):t.value}function Km(t,e){let n=e.split("."),i=t;for(let s of n)if(Zo(i))i=i.value.get(s)??new Fe;else if(i instanceof xe){let r=parseInt(s,10);if(!isNaN(r)&&r>=0&&r<i.value.length)i=i.value[r];else return new Fe}else return new Fe;return i}function Fh(t,e,n=!1){if(t instanceof Pe&&e instanceof Pe)return 0;if(t instanceof Pe||e instanceof Pe)throw new Error(`Cannot compare ${t.type} with ${e.type}`);if(t instanceof Fe&&e instanceof Fe)return 0;if(t instanceof Fe||e instanceof Fe)throw new Error(`Cannot compare ${t.type} with ${e.type}`);if(ta(t)&&ta(e)){let i=na(t),s=na(e);return i<s?-1:i>s?1:0}if(t.type!==e.type)throw new Error(`Cannot compare different types: ${t.type} and ${e.type}`);if(t.type==="StringValue"){let i=t.value,s=e.value;return n||(i=i.toLowerCase(),s=s.toLowerCase()),i<s?-1:i>s?1:0}else throw new Error(`Cannot compare type: ${t.type}`)}function Rh(t){if(t.type==="Identifier")return{name:t.value};let e=t;return{name:e.key.value,defaultValue:e.value}}function Gm(t){return t==="caller"||t==="kwargs"||t==="varargs"}function Ub(t,e){let n=new Set,i=new Set,s=h=>{Gm(h)&&n.add(h)},r=h=>{if(h.type==="Identifier")s(h.value);else if(h.type==="TupleLiteral")for(let l of h.value)r(l)},o=h=>{s(Rh(h).name)},a=h=>{for(let l of h){let f=Rh(l);f.defaultValue&&c(f.defaultValue)}},u=h=>{h.type==="CallExpression"&&c(h.args)},c=h=>{if(Array.isArray(h)){for(let l of h)c(l);return}if(h instanceof Map){for(let[l,f]of h)c(l),c(f);return}if(h instanceof Mt)switch(h.type){case"For":{let l=h;if(r(l.loopvar),l.iterable.type==="SelectExpression"){let f=l.iterable;c(f.lhs),c(l.body),c(l.defaultBlock),c(f.test);return}c(l.iterable),c(l.body),c(l.defaultBlock);return}case"Set":{let l=h;r(l.assignee),c(l.value),c(l.body);return}case"Macro":{let l=h;for(let f of l.args)o(f);a(l.args),c(l.body);return}case"CallStatement":{let l=h;c(l.call);for(let f of l.callerArgs??[])o(f);a(l.callerArgs??[]),c(l.body);return}case"FilterStatement":{let l=h;c(l.body),u(l.filter);return}case"Identifier":{let l=h.value;Gm(l)&&!n.has(l)&&i.add(l);return}case"MemberExpression":{let l=h;c(l.object),l.computed&&c(l.property);return}case"FilterExpression":{let l=h;c(l.operand),u(l.filter);return}case"TestExpression":c(h.operand);return;case"SelectExpression":{let l=h;c(l.test),c(l.lhs);return}case"KeywordArgumentExpression":c(h.value);return;default:for(let l of Object.values(h))c(l)}};for(let h of t)o(h);return c(e),i}var jm=new WeakMap;function Um(t){let e=jm.get(t);if(e===void 0){let n=t.type==="Macro"?t.args:t.callerArgs??[];e=Ub(n,t.body),jm.set(t,e)}return e}var Wb=class{global;constructor(t){this.global=t??new dn}run(t){return this.evaluate(t,this.global)}evaluateBinaryExpression(t,e){let n=t.operator.value,i=this.evaluate(t.left,e);switch(n){case"and":return i.__bool__().value?this.evaluate(t.right,e):i;case"or":return i.__bool__().value?i:this.evaluate(t.right,e)}let s=this.evaluate(t.right,e);switch(n){case"==":return new pe(i.value==s.value);case"!=":return new pe(i.value!=s.value)}if((i instanceof de||i instanceof $e)&&(s instanceof de||s instanceof $e)&&n!=="~"&&n!=="**"){let r=i.value,o=s.value;switch(n){case"+":case"-":case"*":{let a=n==="+"?r+o:n==="-"?r-o:r*o;return i instanceof $e||s instanceof $e?new $e(a):new de(a)}case"/":return new $e(r/o);case"//":{let a=Math.floor(r/o);return i instanceof $e||s instanceof $e?new $e(a):new de(a)}case"%":{let a=r%o;return i instanceof $e||s instanceof $e?new $e(a):new de(a)}case"<":return new pe(r<o);case">":return new pe(r>o);case">=":return new pe(r>=o);case"<=":return new pe(r<=o)}}else if(i instanceof Fe||s instanceof Fe){if(s instanceof Fe&&["in","not in"].includes(n))return new pe(n==="not in");if(n==="~"&&!(i instanceof Pe||s instanceof Pe)){let r=i instanceof Fe?"":i.value.toString(),o=s instanceof Fe?"":s.value.toString();return new ne(r+o)}throw new Error(`Cannot perform operation ${n} on undefined values`)}else{if(i instanceof Pe||s instanceof Pe)throw new Error("Cannot perform operation on null values");if(n==="~")return new ne(i.value.toString()+s.value.toString());if(n==="**"&&ta(i)&&ta(s)){let r=na(i),o=na(s);if(r===0&&o<0)throw new Error("0.0 cannot be raised to a negative power");let a=r**o;if(!Number.isFinite(a))throw new Error("Exponentiation result is not a finite real number");return i instanceof $e||s instanceof $e||o<0?new $e(a):new de(a)}else if(i instanceof xe&&s instanceof xe){if(n==="+")return new xe(i.value.concat(s.value))}else if(s instanceof xe){let r=s.value.find(o=>o.value===i.value)!==void 0;switch(n){case"in":return new pe(r);case"not in":return new pe(!r)}}}if((i instanceof ne||s instanceof ne)&&n==="+")return new ne(i.value.toString()+s.value.toString());if(i instanceof ne&&s instanceof ne)switch(n){case"in":return new pe(s.value.includes(i.value));case"not in":return new pe(!s.value.includes(i.value))}if(i instanceof ne&&s instanceof rt)switch(n){case"in":return new pe(s.value.has(i.value));case"not in":return new pe(!s.value.has(i.value))}throw new SyntaxError(`Unknown operator "${n}" between ${i.type} and ${s.type}`)}evaluateCallArguments(t,e){for(let i of t){let s=i.type;if(s==="KeywordArgumentExpression"||s==="SpreadExpression"||s==="KeywordSpreadExpression"){let[r,o]=this.evaluateArguments(t,e);return o.size>0&&r.push(new zi(o)),r}}let n=new Array(t.length);for(let i=0;i<t.length;++i)n[i]=this.evaluate(t[i],e);return n}evaluateArguments(t,e){let n=[],i=new Map,s=(r,o)=>{if(i.has(r))throw new Error(`Got multiple values for keyword argument '${r}'`);i.set(r,o)};for(let r of t)if(r.type==="SpreadExpression"){let o=r,a=this.evaluate(o.argument,e);if(!(a instanceof xe))throw new Error(`Cannot unpack non-iterable type: ${a.type}`);for(let u of a.value)n.push(u)}else r.type!=="KeywordArgumentExpression"&&r.type!=="KeywordSpreadExpression"&&n.push(this.evaluate(r,e));for(let r of t)if(r.type==="KeywordArgumentExpression"){let o=r;s(o.key.value,this.evaluate(o.value,e))}else if(r.type==="KeywordSpreadExpression"){let o=r,a=this.evaluate(o.argument,e);if(!(a instanceof rt))throw new Error(`Argument after ** must be a mapping, not ${a.type}`);for(let[u,c]of a.value)s(u,c)}return[n,i]}applyFilter(t,e,n){if(e.type==="Identifier"){let i=e;if(i.value==="safe")return t;if(i.value==="tojson")return new ne(On(t,{}));if(t instanceof xe)switch(i.value){case"list":return t;case"first":return t.value[0];case"last":return t.value[t.value.length-1];case"length":return new de(t.value.length);case"reverse":return new xe(t.value.slice().reverse());case"sort":return new xe(t.value.slice().sort((s,r)=>Fh(s,r,!1)));case"join":return new ne(t.value.map(s=>s.value).join(""));case"string":return new ne(On(t,{},0,!1));case"unique":{let s=new Set,r=[];for(let o of t.value)s.has(o.value)||(s.add(o.value),r.push(o));return new xe(r)}default:throw new Error(`Unknown ArrayValue filter: ${i.value}`)}else if(t instanceof ne)switch(i.value){case"length":case"upper":case"lower":case"title":case"capitalize":{let s=t.builtins.get(i.value);if(s instanceof qe)return s.value([],n);if(s instanceof de)return s;throw new Error(`Unknown StringValue filter: ${i.value}`)}case"trim":return new ne(t.value.trim());case"indent":return new ne(t.value.split(`
`).map((s,r)=>r===0||s.length===0?s:"    "+s).join(`
`));case"join":case"string":return t;case"int":{let s=parseInt(t.value,10);return new de(isNaN(s)?0:s)}case"float":{let s=parseFloat(t.value);return new $e(isNaN(s)?0:s)}default:throw new Error(`Unknown StringValue filter: ${i.value}`)}else if(t instanceof de||t instanceof $e)switch(i.value){case"abs":return t instanceof de?new de(Math.abs(t.value)):new $e(Math.abs(t.value));case"int":return new de(Math.trunc(t.value)+0);case"float":return new $e(t.value);case"string":return new ne(t.toString());default:throw new Error(`Unknown NumericValue filter: ${i.value}`)}else if(t instanceof rt)switch(i.value){case"items":return new xe(Array.from(t.value.entries()).map(([s,r])=>new xe([new ne(s),r])));case"length":return new de(t.value.size);default:{let s=t.builtins.get(i.value);if(s)return s instanceof qe?s.value([],n):s;throw new Error(`Unknown ObjectValue filter: ${i.value}`)}}else if(t instanceof pe)switch(i.value){case"bool":return new pe(t.value);case"int":return new de(t.value?1:0);case"float":return new $e(t.value?1:0);case"string":return new ne(t.value?"true":"false");default:throw new Error(`Unknown BooleanValue filter: ${i.value}`)}throw new Error(`Cannot apply filter "${i.value}" to type: ${t.type}`)}else if(e.type==="CallExpression"){let i=e;if(i.callee.type!=="Identifier")throw new Error(`Unknown filter: ${i.callee.type}`);let s=i.callee.value;if(s==="tojson"){let[,r]=this.evaluateArguments(i.args,n),o=r.get("indent")??new Pe;if(!(o instanceof de||o instanceof Pe))throw new Error("If set, indent must be a number");let a=r.get("ensure_ascii")??new pe(!1);if(!(a instanceof pe))throw new Error("If set, ensure_ascii must be a boolean");let u=r.get("sort_keys")??new pe(!1);if(!(u instanceof pe))throw new Error("If set, sort_keys must be a boolean");let c=r.get("separators")??new Pe,h=null;if(c instanceof xe||c instanceof Lm){if(c.value.length!==2)throw new Error("separators must be a tuple of two strings");let[l,f]=c.value;if(!(l instanceof ne)||!(f instanceof ne))throw new Error("separators must be a tuple of two strings");h=[l.value,f.value]}else if(!(c instanceof Pe))throw new Error("If set, separators must be a tuple of two strings");return new ne(On(t,{indent:o.value,ensureAscii:a.value,sortKeys:u.value,separators:h}))}else if(s==="join"){let r;if(t instanceof ne)r=Array.from(t.value);else if(t instanceof xe)r=t.value.map(c=>c.value);else throw new Error(`Cannot apply filter "${s}" to type: ${t.type}`);let[o,a]=this.evaluateArguments(i.args,n),u=o.at(0)??a.get("separator")??new ne("");if(!(u instanceof ne))throw new Error("separator must be a string");return new ne(r.join(u.value))}else if(s==="int"||s==="float"){let[r,o]=this.evaluateArguments(i.args,n),a=r.at(0)??o.get("default")??(s==="int"?new de(0):new $e(0));if(t instanceof ne){let u=s==="int"?parseInt(t.value,10):parseFloat(t.value);return isNaN(u)?a:s==="int"?new de(u):new $e(u)}else{if(t instanceof de||t instanceof $e)return s==="int"?new de(Math.trunc(t.value)+0):new $e(t.value);if(t instanceof pe)return s==="int"?new de(t.value?1:0):new $e(t.value?1:0);throw new Error(`Cannot apply filter "${s}" to type: ${t.type}`)}}else if(s==="default"){let[r,o]=this.evaluateArguments(i.args,n),a=r[0]??new ne(""),u=r[1]??o.get("boolean")??new pe(!1);if(!(u instanceof pe))throw new Error("`default` filter flag must be a boolean");return t instanceof Fe||u.value&&!t.__bool__().value?a:t}if(t instanceof xe){switch(s){case"sort":{let[r,o]=this.evaluateArguments(i.args,n),a=r.at(0)??o.get("reverse")??new pe(!1);if(!(a instanceof pe))throw new Error("reverse must be a boolean");let u=r.at(1)??o.get("case_sensitive")??new pe(!1);if(!(u instanceof pe))throw new Error("case_sensitive must be a boolean");let c=r.at(2)??o.get("attribute")??new Pe;if(!(c instanceof ne||c instanceof de||c instanceof Pe))throw new Error("attribute must be a string, integer, or null");let h=l=>{if(c instanceof Pe)return l;let f=c instanceof de?String(c.value):c.value;return Km(l,f)};return new xe(t.value.slice().sort((l,f)=>{let p=h(l),d=h(f),m=Fh(p,d,u.value);return a.value?-m:m}))}case"selectattr":case"rejectattr":{let r=s==="selectattr";if(t.value.some(l=>!Zo(l)))throw new Error(`\`${s}\` can only be applied to array of objects`);if(i.args.some(l=>l.type!=="StringLiteral"))throw new Error(`arguments of \`${s}\` must be strings`);let[o,a,u]=i.args.map(l=>this.evaluate(l,n)),c;if(a){let l=n.tests.get(a.value);if(!l)throw new Error(`Unknown test: ${a.value}`);c=l}else c=(...l)=>l[0].__bool__().value;let h=t.value.filter(l=>{let f=l.value.get(o.value),p=f?c(f,u):!1;return r?p:!p});return new xe(h)}case"map":{let[,r]=this.evaluateArguments(i.args,n);if(r.has("attribute")){let o=r.get("attribute");if(!(o instanceof ne))throw new Error("attribute must be a string");let a=r.get("default"),u=t.value.map(c=>{if(!Zo(c))throw new Error("items in map must be an object");let h=Km(c,o.value);return h instanceof Fe?a??new Fe:h});return new xe(u)}else throw new Error("`map` expressions without `attribute` set are not currently supported.")}}throw new Error(`Unknown ArrayValue filter: ${s}`)}else if(t instanceof ne){switch(s){case"indent":{let[r,o]=this.evaluateArguments(i.args,n),a=r.at(0)??o.get("width")??new de(4);if(!(a instanceof de||a instanceof ne))throw new Error("width must be an integer or a string");let u=r.at(1)??o.get("first")??new pe(!1),c=r.at(2)??o.get("blank")??new pe(!1),h=t.value.split(`
`),l=a instanceof ne?a.value:" ".repeat(Math.max(0,a.value)),f=h.map((p,d)=>!u.value&&d===0||!c.value&&p.length===0?p:l+p);return new ne(f.join(`
`))}case"replace":{let r=t.builtins.get("replace");if(!(r instanceof qe))throw new Error("replace filter not available");let[o,a]=this.evaluateArguments(i.args,n);return r.value([...o,new zi(a)],n)}}throw new Error(`Unknown StringValue filter: ${s}`)}else if(t instanceof rt){let r=t.builtins.get(s);if(r&&r instanceof qe)return r.value(this.evaluateCallArguments(i.args,n),n);throw new Error(`Unknown ObjectValue filter: ${s}`)}else throw new Error(`Cannot apply filter "${s}" to type: ${t.type}`)}throw new Error(`Unknown filter: ${e.type}`)}evaluateFilterExpression(t,e){let n=this.evaluate(t.operand,e);return this.applyFilter(n,t.filter,e)}evaluateTestExpression(t,e){let n=this.evaluate(t.operand,e),i=e.tests.get(t.test.value);if(!i)throw new Error(`Unknown test: ${t.test.value}`);let s=i(n);return new pe(t.negate?!s:s)}evaluateSelectExpression(t,e){return this.evaluate(t.test,e).__bool__().value?this.evaluate(t.lhs,e):new Fe}evaluateUnaryExpression(t,e){let n=this.evaluate(t.argument,e);switch(t.operator.value){case"not":return new pe(!n.__bool__().value);case"+":case"-":{let i=t.operator.value==="-"?-1:1;if(n instanceof de||n instanceof $e||n instanceof pe){let s=n instanceof pe?n.value?1:0:n.value,r=i*s;return n instanceof $e?new $e(r):new de(r)}throw new SyntaxError(`Unknown operator "${t.operator.value}" for ${n.type}`)}default:throw new SyntaxError(`Unknown operator: ${t.operator.value}`)}}evaluateTernaryExpression(t,e){return this.evaluate(t.condition,e).__bool__().value?this.evaluate(t.trueExpr,e):this.evaluate(t.falseExpr,e)}evalProgram(t,e){return this.evaluateBlock(t.body,e)}evaluateBlock(t,e){return new ne(this.renderBlock(t,e))}renderBlock(t,e){let n="";for(let i=0;i<t.length;++i){let s=t[i];switch(s.type){case"StringLiteral":n+=s.value;break;case"If":n+=this.renderIf(s,e);break;case"For":n+=this.renderFor(s,e);break;case"Set":this.executeSet(s,e);break;case"Comment":break;default:{let r=this.evaluate(s,e);r.type!=="NullValue"&&r.type!=="UndefinedValue"&&(n+=r.toString())}}}return n}evaluateIdentifier(t,e){return e.lookupVariable(t.value)}evaluateCallExpression(t,e){let n=this.evaluateCallArguments(t.args,e),i=this.evaluate(t.callee,e);if(i.type!=="FunctionValue")throw new Error(`Cannot call something that is not a function: got ${i.type}`);return i.value(n,e)}evaluateSliceExpression(t,e,n){if(!(t instanceof xe||t instanceof ne))throw new Error("Slice object must be an array or string");let i=this.evaluate(e.start,n),s=this.evaluate(e.stop,n),r=this.evaluate(e.step,n);if(!(i instanceof de||i instanceof Fe))throw new Error("Slice start must be numeric or undefined");if(!(s instanceof de||s instanceof Fe))throw new Error("Slice stop must be numeric or undefined");if(!(r instanceof de||r instanceof Fe))throw new Error("Slice step must be numeric or undefined");return t instanceof xe?new xe(Om(t.value,i.value,s.value,r.value)):new ne(Om(Array.from(t.value),i.value,s.value,r.value).join(""))}evaluateMemberExpression(t,e){let n=this.evaluate(t.object,e),i;if(t.computed){if(t.property.type==="SliceExpression")return this.evaluateSliceExpression(n,t.property,e);i=this.evaluate(t.property,e)}else t.property.type==="IntegerLiteral"?i=new de(t.property.value):i=new ne(t.property.value);let s;if(Zo(n)){if(!(i instanceof ne))throw new Error(`Cannot access property with non-string: got ${i.type}`);s=n.value.get(i.value)??(n instanceof rt?n.builtins.get(i.value):void 0)}else if(n instanceof xe||n instanceof ne)if(i instanceof de)if(n instanceof ne){let r=n.value.at(i.value);s=r===void 0?void 0:new ne(r)}else s=n.value.at(i.value);else if(i instanceof ne)s=n.builtins.get(i.value);else throw new Error(`Cannot access property with non-string/non-number: got ${i.type}`);else{if(!(i instanceof ne))throw new Error(`Cannot access property with non-string: got ${i.type}`);s=n.builtins.get(i.value)}return s instanceof zt?s:new Fe}executeSet(t,e){let n=t.value?this.evaluate(t.value,e):this.evaluateBlock(t.body,e);if(t.assignee.type==="Identifier"){let i=t.assignee.value;e.setVariable(i,n)}else if(t.assignee.type==="TupleLiteral"){let i=t.assignee;if(!(n instanceof xe))throw new Error(`Cannot unpack non-iterable type in set: ${n.type}`);let s=n.value;if(s.length!==i.value.length)throw new Error(`Too ${i.value.length>s.length?"few":"many"} items to unpack in set`);for(let r=0;r<i.value.length;++r){let o=i.value[r];if(o.type!=="Identifier")throw new Error(`Cannot unpack to non-identifier in set: ${o.type}`);e.setVariable(o.value,s[r])}}else if(t.assignee.type==="MemberExpression"){let i=t.assignee,s=this.evaluate(i.object,e);if(!(s instanceof Ch))throw new Error("cannot assign attribute on non-namespace object");if(i.property.type!=="Identifier")throw new Error("Cannot assign to member with non-identifier property");s.value.set(i.property.value,n)}else throw new Error(`Invalid LHS inside assignment expression: ${JSON.stringify(t.assignee)}`)}renderIf(t,e){let n=this.evaluate(t.test,e);return this.renderBlock(n.__bool__().value?t.body:t.alternate,e)}bindLoopVariable(t,e,n){if(t.type==="Identifier")n.setVariable(t.value,e);else{let i=t.value,s=e.value;for(let r=0;r<i.length;++r){if(i[r].type!=="Identifier")throw new Error(`Cannot unpack non-identifier type: ${i[r].type}`);n.setVariable(i[r].value,s[r])}}}renderFor(t,e){let n=new dn(e),i,s;if(t.iterable.type==="SelectExpression"){let h=t.iterable;s=this.evaluate(h.lhs,n),i=h.test}else s=this.evaluate(t.iterable,n);if(!(s instanceof xe||s instanceof rt))throw new Error(`Expected iterable or object type in for loop: got ${s.type}`);s instanceof rt&&(s=s.keys());let r=t.loopvar,o=s.value,a;if(r.type==="Identifier"&&!i)a=o.slice();else{a=[];for(let h=0;h<o.length;++h){let l=o[h];if(r.type==="TupleLiteral"){if(l.type!=="ArrayValue")throw new Error(`Cannot unpack non-iterable type: ${l.type}`);let f=r.value.length,p=l.value.length;if(f!==p)throw new Error(`Too ${f>p?"few":"many"} items to unpack`)}else if(r.type!=="Identifier")throw new Error(`Invalid loop variable(s): ${r.type}`);if(i){let f=new dn(n);if(this.bindLoopVariable(r,l,f),!this.evaluate(i,f).__bool__().value)continue}a.push(l)}}let u="",c=!0;for(let h=0;h<a.length;++h){n.setVariable("loop",new Hm(h,a.length,h>0?a[h-1]:void 0,h<a.length-1?a[h+1]:void 0)),this.bindLoopVariable(r,a[h],n);try{u+=this.renderBlock(t.body,n)}catch(l){if(l instanceof Dm)continue;if(l instanceof Bm)break;throw l}c=!1}return c&&(u+=this.renderBlock(t.defaultBlock,n)),u}bindMacroArguments(t,e,n,i,s){let r=i.slice(),o=new Map;r.at(-1)instanceof zi&&(o=new Map(r.pop().value));let a=[];for(let u=0;u<e.length;++u){let{name:c,defaultValue:h}=Rh(e[u]),l=r[u];l===void 0&&o.has(c)&&(l=o.get(c),o.delete(c)),l===void 0&&h!==void 0&&a.push([c,h]),s.setVariable(c,l??new Fe)}if(n.has("kwargs"))s.setVariable("kwargs",new rt(o));else if(o.size>0)throw new Error(`macro ${t} takes no keyword argument '${o.keys().next().value}'`);if(n.has("varargs"))s.setVariable("varargs",new xe(r.slice(e.length)));else if(r.length>e.length)throw new Error(`macro ${t} takes not more than ${e.length} argument(s)`);for(let[u,c]of a)s.setVariable(u,this.evaluate(c,s))}evaluateMacro(t,e){let n=Um(t);return e.setVariable(t.name.value,new qe((i,s)=>{let r=e;if(n.has("caller")){let a=s[zm]?s.variables.get("caller"):void 0;r=new dn(e),r.setVariable("caller",a??new Fe)}let o=new dn(r);return this.bindMacroArguments(`'${t.name.value}'`,t.args,n,i,o),this.evaluateBlock(t.body,o)})),new Pe}evaluateCallStatement(t,e){let n=t.callerArgs??[],i=Um(t),s=new qe(c=>{let h=new dn(e);return this.bindMacroArguments("None",n,i,c,h),this.evaluateBlock(t.body,h)}),[r,o]=this.evaluateArguments(t.call.args,e);r.push(new zi(o));let a=this.evaluate(t.call.callee,e);if(a.type!=="FunctionValue")throw new Error(`Cannot call something that is not a function: got ${a.type}`);let u=new dn(e);return u[zm]=!0,u.setVariable("caller",s),a.value(r,u)}evaluateFilterStatement(t,e){let n=this.evaluateBlock(t.body,e);return this.applyFilter(n,t.filter,e)}evaluate(t,e){if(!t)return new Fe;switch(t.type){case"Identifier":return this.evaluateIdentifier(t,e);case"IntegerLiteral":return new de(t.value);case"BinaryExpression":return this.evaluateBinaryExpression(t,e);case"StringLiteral":return new ne(t.value);case"MemberExpression":return this.evaluateMemberExpression(t,e);case"CallExpression":return this.evaluateCallExpression(t,e);case"FilterExpression":return this.evaluateFilterExpression(t,e);case"TestExpression":return this.evaluateTestExpression(t,e);case"Ternary":return this.evaluateTernaryExpression(t,e);case"UnaryExpression":return this.evaluateUnaryExpression(t,e);case"FloatLiteral":return new $e(t.value);case"ArrayLiteral":return new xe(t.value.map(n=>this.evaluate(n,e)));case"TupleLiteral":return new Lm(t.value.map(n=>this.evaluate(n,e)));case"ObjectLiteral":{let n=new Map;for(let[i,s]of t.value){let r=this.evaluate(i,e);if(!(r instanceof ne))throw new Error(`Object keys must be strings: got ${r.type}`);n.set(r.value,this.evaluate(s,e))}return new rt(n)}case"SelectExpression":return this.evaluateSelectExpression(t,e);case"If":return new ne(this.renderIf(t,e));case"Set":return this.executeSet(t,e),new Pe;case"For":return new ne(this.renderFor(t,e));case"Macro":return this.evaluateMacro(t,e);case"CallStatement":return this.evaluateCallStatement(t,e);case"FilterStatement":return this.evaluateFilterStatement(t,e);case"Comment":return new Pe;case"Break":throw new Bm;case"Continue":throw new Dm;case"Program":return this.evalProgram(t,e);default:throw new SyntaxError(`Unknown node type: ${t.type}`)}}};function ea(t){switch(typeof t){case"number":return Number.isInteger(t)?new de(t):new $e(t);case"string":return new ne(t);case"boolean":return new pe(t);case"undefined":return new Fe;case"object":return t===null?new Pe:Array.isArray(t)?new xe(t.map(ea)):new rt(new Map(Object.entries(t).map(([e,n])=>[e,ea(n)])));case"function":return new qe((e,n)=>{let i=t(...e.map(s=>s.value))??null;return ea(i)});default:throw new Error(`Cannot convert to runtime value: ${t}`)}}var Ve=`
`,Hb="{%- ",Qb=" -%}",Le=Object.freeze({CONDITIONAL:0,LOGICAL_OR:1,LOGICAL_AND:2,LOGICAL_NOT:3,COMPARISON:4,ADDITIVE:5,MULTIPLICATIVE:6,EXPONENTIATION:7,TEST:8,FILTER:9,UNARY_SIGN:10,ATOM:11});function Vm(t){switch(t.operator.type){case"ExponentiationBinaryOperator":return Le.EXPONENTIATION;case"MultiplicativeBinaryOperator":return Le.MULTIPLICATIVE;case"AdditiveBinaryOperator":return Le.ADDITIVE;case"ComparisonBinaryOperator":return Le.COMPARISON;case"Identifier":return t.operator.value==="and"?Le.LOGICAL_AND:t.operator.value==="in"||t.operator.value==="not in"?Le.COMPARISON:Le.LOGICAL_OR}return Le.LOGICAL_OR}function Xm(t){switch(t.type){case"SelectExpression":case"Ternary":return Le.CONDITIONAL;case"BinaryExpression":return Vm(t);case"UnaryExpression":return t.operator.value==="not"?Le.LOGICAL_NOT:Le.UNARY_SIGN;case"TestExpression":return Le.TEST;case"FilterExpression":return Le.FILTER;default:return Le.ATOM}}function It(t,e){let n=Be(t);return Xm(t)<e?`(${n})`:n}function Vb(t,e="	"){let n=typeof e=="number"?" ".repeat(e):e;return Lt(t.body,0,n).replace(/\n$/,"")}function nt(...t){return Hb+t.join(" ")+Qb}function Lt(t,e,n){return t.map(i=>Xb(i,e,n)).join(Ve)}function ia(t){return t.map(e=>Be(e)).join(", ")}function Xb(t,e,n){let i=n.repeat(e);switch(t.type){case"Program":return Lt(t.body,e,n);case"If":return Yb(t,e,n);case"For":return Jb(t,e,n);case"Set":return Zb(t,e,n);case"Macro":return ek(t,e,n);case"Break":return i+nt("break");case"Continue":return i+nt("continue");case"CallStatement":return tk(t,e,n);case"FilterStatement":return nk(t,e,n);case"Comment":return i+"{# "+t.value+" #}";default:return i+"{{- "+Be(t)+" -}}"}}function Yb(t,e,n){let i=n.repeat(e),s=[],r=t;for(;r&&(s.push({test:r.test,body:r.body}),r.alternate.length===1&&r.alternate[0].type==="If");)r=r.alternate[0];let o=i+nt("if",Be(s[0].test))+Ve+Lt(s[0].body,e+1,n);for(let a=1;a<s.length;++a)o+=Ve+i+nt("elif",Be(s[a].test))+Ve+Lt(s[a].body,e+1,n);return r&&r.alternate.length>0&&(o+=Ve+i+nt("else")+Ve+Lt(r.alternate,e+1,n)),o+=Ve+i+nt("endif"),o}function Jb(t,e,n){let i=n.repeat(e),s="";if(t.iterable.type==="SelectExpression"){let o=t.iterable;s=`${Be(o.lhs)} if ${Be(o.test)}`}else s=Be(t.iterable);let r=i+nt("for",Be(t.loopvar),"in",s)+Ve+Lt(t.body,e+1,n);return t.defaultBlock.length>0&&(r+=Ve+i+nt("else")+Ve+Lt(t.defaultBlock,e+1,n)),r+=Ve+i+nt("endfor"),r}function Zb(t,e,n){let i=n.repeat(e),s=Be(t.assignee),r=t.value?Be(t.value):"",o=i+nt("set",`${s}${t.value?" = "+r:""}`);return t.body.length===0?o:o+Ve+Lt(t.body,e+1,n)+Ve+i+nt("endset")}function ek(t,e,n){let i=n.repeat(e),s=ia(t.args);return i+nt("macro",`${t.name.value}(${s})`)+Ve+Lt(t.body,e+1,n)+Ve+i+nt("endmacro")}function tk(t,e,n){let i=n.repeat(e),s=t.callerArgs&&t.callerArgs.length>0?`(${ia(t.callerArgs)})`:"",r=Be(t.call),o=i+nt(`call${s}`,r)+Ve;return o+=Lt(t.body,e+1,n)+Ve,o+=i+nt("endcall"),o}function nk(t,e,n){let i=n.repeat(e),s=t.filter.type==="Identifier"?t.filter.value:Be(t.filter),r=i+nt("filter",s)+Ve;return r+=Lt(t.body,e+1,n)+Ve,r+=i+nt("endfilter"),r}function Be(t){switch(t.type){case"SpreadExpression":return`*${Be(t.argument)}`;case"KeywordSpreadExpression":return`**${Be(t.argument)}`;case"Identifier":return t.value;case"IntegerLiteral":return`${t.value}`;case"FloatLiteral":{let e=t.value;return Object.is(e,-0)?"-0.0":e%1===0?e.toFixed(1):e.toString()}case"StringLiteral":return JSON.stringify(t.value);case"BinaryExpression":{let e=t,n=Vm(e),i=It(e.left,n),s=It(e.right,n+1);return`${i} ${e.operator.value} ${s}`}case"UnaryExpression":{let e=t,n=e.argument.type==="UnaryExpression"?Xm(e):Le.ATOM;return e.operator.value+(e.operator.value==="not"?" ":"")+It(e.argument,n)}case"CallExpression":{let e=t,n=ia(e.args);return`${Be(e.callee)}(${n})`}case"MemberExpression":{let e=t,n=It(e.object,Le.ATOM),i=Be(e.property);return!e.computed&&e.property.type!=="Identifier"&&e.property.type!=="IntegerLiteral"&&(i=`(${i})`),e.computed?`${n}[${i}]`:`${n}.${i}`}case"FilterExpression":{let e=t,n=It(e.operand,Le.FILTER);return e.filter.type==="CallExpression"?`${n} | ${Be(e.filter)}`:`${n} | ${e.filter.value}`}case"SelectExpression":{let e=t;return`${It(e.lhs,Le.LOGICAL_OR)} if ${It(e.test,Le.LOGICAL_OR)}`}case"TestExpression":{let e=t;return`${It(e.operand,Le.TEST)} is${e.negate?" not":""} ${e.test.value}`}case"ArrayLiteral":case"TupleLiteral":{let e=ia(t.value),n=t.type==="ArrayLiteral"?"[]":"()";return`${n[0]}${e}${n[1]}`}case"ObjectLiteral":return`{${Array.from(t.value.entries()).map(([n,i])=>`${Be(n)}: ${Be(i)}`).join(", ")}}`;case"SliceExpression":{let e=t,n=e.start?Be(e.start):"",i=e.stop?Be(e.stop):"",s=e.step?`:${Be(e.step)}`:"";return`${n}:${i}${s}`}case"KeywordArgumentExpression":{let e=t;return`${e.key.value}=${Be(e.value)}`}case"Ternary":{let e=t;return`${It(e.trueExpr,Le.LOGICAL_OR)} if ${It(e.condition,Le.LOGICAL_OR)} else ${It(e.falseExpr,Le.CONDITIONAL)}`}default:throw new Error(`Unknown expression type: ${t.type}`)}}var Ym=class{parsed;constructor(t){let e=lb(t,{lstrip_blocks:!0,trim_blocks:!0});this.parsed=Pb(e)}render(t){let e=new dn;if(jb(e),t)for(let[s,r]of Object.entries(t))e.set(s,r);return new Wb(e).run(this.parsed).value}format(t){return Vb(this.parsed,t?.indent||"	")}};var ik=class{constructor(t){this.trie=this._build_trie(t)}_build_trie(t){let e=Object.create(null);for(let n of t){let i=e;for(let s=0;s<n.length;++s){let r=n[s];i=i[r]??=Object.create(null)}i.end=n}return e}split(t){let e=[],n=t.length,i=0,s=0;for(;s<n;){let r=this.trie,o=null,a=s;for(;a<n&&(r=r[t[a]]);)r.end&&(o=r.end),++a;o?(s>i&&e.push(t.slice(i,s)),e.push(o),s+=o.length,i=s):++s}return i<n&&e.push(t.slice(i)),e}},Jm=ik,sk=class{constructor(t){this.content=t.content,this.id=t.id,this.single_word=t.single_word??!1,this.lstrip=t.lstrip??!1,this.rstrip=t.rstrip??!1,this.special=t.special??!1,this.normalized=t.normalized??!this.special}},rk=sk,ug=(t,e)=>{try{return new RegExp(t,e)}catch(n){if(!(n instanceof SyntaxError))throw n;let i=new Map,s=t.replace(/(\\[pP])\{([^}=]+)\}/g,(r,o,a,u)=>{let c=0;for(let l=u-1;l>=0&&t[l]==="\\";--l)++c;if(c%2===1)return r;let h=i.get(a);if(h===void 0){try{new RegExp(`\\p{${a}}`,"u"),h=a}catch{h=`Script=${a}`}i.set(a,h)}return`${o}{${h}}`});if(s===t)throw n;try{return new RegExp(s,e)}catch{throw n}}},qh=t=>t.replace(/ \./g,".").replace(/ \?/g,"?").replace(/ \!/g,"!").replace(/ ,/g,",").replace(/ \' /g,"'").replace(/ n't/g,"n't").replace(/ 'm/g,"'m").replace(/ 's/g,"'s").replace(/ 've/g,"'ve").replace(/ 're/g,"'re"),aa=(t,e=!0)=>{if(t.Regex!==void 0){let n=kk(vk(t.Regex));return ug(n,"gu")}else if(t.String!==void 0){let n=_k(t.String);return new RegExp(e?n:`(${n})`,"gu")}else return console.warn("Unknown pattern type:",t),null},Gi="\\p{Alphabetic}\\p{M}\\p{Nd}\\p{Pc}",cg=`${Gi}\\u00B2\\u00B3\\u00B9\\u00BC-\\u00BE`,Jt=`[${cg}]`,lg=`[^${cg}]`,ok=`(?:(?<!${Jt})(?=${Jt})|(?<=${Jt})(?!${Jt}))`,ak=`(?:(?<!${Jt})(?!${Jt})|(?<=${Jt})(?=${Jt}))`,uk="(?:(?<![\\s\\S])|(?<=\\n))",ck="(?:(?=\\n)|(?![\\s\\S]))",Us="0-9A-Fa-f",lk=new Map([["A","(?<![\\s\\S])"],["z","(?![\\s\\S])"],["Z","(?=\\n?(?![\\s\\S]))"],["h",`[${Us}]`],["H",`[^${Us}]`],["w",Jt],["W",lg],["d","\\p{Nd}"],["D","\\P{Nd}"],["s","\\p{White_Space}"],["S","\\P{White_Space}"],["b",ok],["B",ak],["a","\\x07"],["e","\\x1B"]]),hk=new Map([["h",Us],["w",Gi],["d","\\p{Nd}"],["D","\\P{Nd}"],["s","\\p{White_Space}"],["S","\\P{White_Space}"],["a","\\x07"],["e","\\x1B"]]),fk=new Map([["W",`[^${Gi}]`],["H",`[^${Us}]`]]),hg=new Map([[`
`,"\\n"],["\r","\\r"],["	","\\t"],["\f","\\f"],["\v","\\v"]]),pk=new Map([["alpha","\\p{Alphabetic}"],["alnum","\\p{Alphabetic}\\p{Nd}"],["digit","\\p{Nd}"],["lower","\\p{Lowercase}"],["upper","\\p{Uppercase}"],["space","\\p{White_Space}"],["blank","\\t\\p{Zs}"],["punct","\\p{P}\\p{S}"],["cntrl","\\p{Cc}"],["word",Gi],["xdigit",Us]]),fg="^$\\.*+?()[]{}|/",dk=/^\(\?(?:<[=!]|<[A-Za-z_][A-Za-z0-9_]*>|[:=!>])/,pg=/^\\([pPxu])\{([^}]*)\}/,mk=/^\{(\d+(?:,\d*)?|,\d+)\}/,gk=/^\[:(\^?)(\p{Alphabetic}+):\]/u,wk=/^\[:\^:\]/,xk=/^\[(?:\.[^\]]*\.\]|=[^\]]*=\])/,dg=/^(?:\\x[0-9A-Fa-f]{2}|\\u[0-9A-Fa-f]{4}|\\c[A-Za-z])/,mg=t=>t>="A"&&t<="Z"||t>="a"&&t<="z",sa=(t,e)=>String.fromCodePoint(t.codePointAt(e)),Zm=t=>{if(!/^[0-9A-Fa-f]{1,8}$/.test(t))return null;let e=Number.parseInt(t,16);if(e>127)return null;let n=String.fromCharCode(e);return mg(n)?`[${n.toLowerCase()}${n.toUpperCase()}]`:null},vk=t=>t.replace(/\[\^\(\\s\|\[([^\]]+)\]\)\]/g,"[^()|\\s$1]"),gg="[\\s\\S]",eg=256,tg=()=>({fragment:"",alternatives:[],tail:null,contains_complex_set:!1}),Nh=t=>{throw new SyntaxError(`Unsupported range with a set-valued character-class operand at index ${t}`)},ra=(t,e,n,i=!0)=>{t.tail==="range"&&Nh(n),t.alternatives.push(e),t.tail="set",t.contains_complex_set=t.contains_complex_set||i},Bn=(t,e,n=!1,i=-1)=>{if(n&&t.tail==="range"&&Nh(i),t.tail==="range"){t.fragment+=e,t.tail="complete_range";return}t.fragment+=e,t.tail=n?"set":"scalar",t.contains_complex_set=t.contains_complex_set||n},yk=(t,e,n)=>{let i=pg.exec(t.slice(e));if(i){let[f,p,d]=i;if(p==="P"&&d==="Word")ra(n,`[^${Gi}]`,e);else{let m=p==="x"?`\\u{${d}}`:p==="p"&&d==="Word"?Gi:f;Bn(n,m,p==="p"||p==="P",e)}return e+f.length}let s=dg.exec(t.slice(e));if(s)return Bn(n,s[0]),e+s[0].length;if(e+1>=t.length)throw new SyntaxError(`Unterminated escape in character class at index ${e}`);let r=sa(t,e+1),o=e+1+r.length,a=hg.get(r);if(a!==void 0)return Bn(n,a),o;let u=fk.get(r);if(u!==void 0)return ra(n,u,e),o;let c=hk.get(r),h,l=!1;return c!==void 0?(h=c,l=r!=="a"&&r!=="e"):/[A-Za-z0-9]/.test(r)?h=`\\${r}`:fg.includes(r)||r==="-"?h=`\\${r}`:h=r,Bn(n,h,l,e),o},wg=t=>t.length===1?t[0]:`(?:(?=(?:${t.join("|")}))${gg})`,ng=t=>{let e=t.fragment.length===0?t.alternatives:[`[${t.fragment}]`,...t.alternatives];return wg(e)},bk=t=>{let e=ug(`^(?:${t})$`,"u"),n="";for(let i=0;i<26;++i){let s=String.fromCharCode(65+i),r=String.fromCharCode(97+i),o=e.test(s),a=e.test(r);o!==a&&(n+=o?r:s)}return n},xg=(t,e,n,i=!0,s=1)=>{if(s>eg)throw new SyntaxError(`Maximum character-class nesting depth of ${eg} exceeded at index ${e}`);let r=e+1,o=t[r]==="^";o&&++r;let a=r,u=[tg()],c=u[0],h=!1;for(;r<t.length;){let l=sa(t,r);if(l==="\\"){r=yk(t,r,c);continue}if(l==="]"){if(r===a){Bn(c,"\\]"),++r;continue}if(c.tail===null)throw u.length>1?new SyntaxError(`Malformed character-class intersection with an empty operand at index ${r}`):new SyntaxError(`Empty character class at index ${e}`);let f=u.some(v=>v.contains_complex_set);if(o&&u.length>1&&h)throw new SyntaxError(`Unsupported outer-negated character-class intersection with a nested negated class containing a Unicode property, POSIX class, or shorthand at index ${e}`);let p=ng(u[0]),d=p;if(u.length>1){let v="";for(let x=1;x<u.length;++x)v+=`(?=${ng(u[x])})`;d=`(?:${v}${p})`}let m=u.length===1&&c.alternatives.length===0,g=c.fragment;if(n&&i){let v=bk(d);v.length>0&&(m?(g+=v,d=`[${g}]`):d=wg([d,`[${v}]`]))}return{atom:o?m?`[^${g}]`:`(?:(?!${d})${gg})`:d,end:r+1,negated:o,contains_complex_set:f,contains_nested_negated_complex_set:h}}if(t.startsWith("&&",r)){if(c.tail===null)throw new SyntaxError(`Malformed character-class intersection with an empty operand at index ${r}`);c=tg(),u.push(c),r+=2;continue}if(l==="["){let f=t.slice(r);if(wk.test(f))throw new SyntaxError(`Malformed empty negated POSIX character class at index ${r}`);let p=gk.exec(f);if(p){let[,m,g]=p,w=pk.get(g);if(w===void 0)throw new SyntaxError(`Unsupported POSIX character class "${g}" at index ${r}`);if(n&&m&&(g==="lower"||g==="upper"))throw new SyntaxError(`Unsupported negated POSIX ${g} class inside an inline case-insensitive group`);m?ra(c,`[^${w}]`,r):Bn(c,w,!0,r),r+=p[0].length;continue}if(xk.test(f))throw new SyntaxError(`Unsupported POSIX collating or equivalence bracket expression at index ${r}`);let d=xg(t,r,n,!1,s+1);ra(c,d.atom,r,d.contains_complex_set),h||=d.contains_nested_negated_complex_set||d.negated&&d.contains_complex_set,r=d.end;continue}if(l==="-"){let f=t[r+1]==="]"||t.startsWith("&&",r+1);c.tail==="set"&&!f&&Nh(r),c.tail===null||c.tail==="range"||c.tail==="complete_range"||f?Bn(c,"\\-"):(c.fragment+="-",c.tail="range"),++r;continue}Bn(c,l==="^"&&c.fragment.length===0?"\\^":l),r+=l.length}throw new SyntaxError(`${u.length>1?"Unterminated character-class intersection":"Unterminated character class"} at index ${e}`)},kk=t=>{let e="",n=-1,i=!1,s=!1,r=[],o=a=>{n=e.length,e+=a,i=!1};for(let a=0;a<t.length;){let u=sa(t,a);if(u==="\\"){let c=pg.exec(t.slice(a));if(c){let[m,g,w]=c,v=m;if(g==="x"){let x=`\\u{${w}}`;v=s?Zm(w)??x:x}else w==="Word"&&(v=g==="p"?Jt:lg);o(v),a+=m.length;continue}let h=dg.exec(t.slice(a));if(h){let m=h[0],g=s&&m[1]!=="c"?Zm(m.slice(2))??m:m;o(g),a+=m.length;continue}if(a+1>=t.length){e+=u;break}let l=sa(t,a+1);if(a+=1+l.length,l==="G")continue;let f=hg.get(l);if(f!==void 0){o(f);continue}let p=lk.get(l),d;p!==void 0?d=p:/[A-Za-z0-9]/.test(l)?d=`\\${l}`:fg.includes(l)?d=`\\${l}`:d=l,o(d);continue}switch(u){case"[":{let c=xg(t,a,s);o(c.atom),a=c.end;continue}case"]":o("\\]"),++a;continue;case".":o("[^\\n]"),++a;continue;case"^":o(uk),++a;continue;case"$":o(ck),++a;continue;case"(":{let c=t.startsWith("(?i:",a),h=c?"(?i:":dk.exec(t.slice(a))?.[0]??"(",l=c||h==="(?>"?"(?:":h;r.push([e.length,s]),c&&(s=!0),e+=l,i=!1,a+=h.length;continue}case")":e+=u,[n,s]=r.pop()??[-1,!1],i=!1,++a;continue;case"|":e+=u,n=-1,i=!1,++a;continue;case"{":{let c=mk.exec(t.slice(a));if(!c||n<0){o("\\{"),++a;continue}let h=c[1].startsWith(",")?`0${c[1]}`:c[1];a+=c[0].length;let l=t[a];l==="+"||l==="*"?(e=`${e.slice(0,n)}(?:${e.slice(n)}{${h}})${l}`,++a):e+=`{${h}}`,i=!0;continue}case"}":o("\\}"),++a;continue;case"+":if(i){++a;continue}e+=u,i=!0,++a;continue;case"*":case"?":e+=u,i=!0,++a;continue;default:o(s&&mg(u)?`[${u.toLowerCase()}${u.toUpperCase()}]`:u),a+=u.length;continue}}return e},_k=t=>t.replace(/[.*+?^${}()|[\]\\]/g,"\\$&"),$k=(t,e,n)=>{let i=[],s=0;for(;s<t.length;){if(i.push(t[s]),(e.get(t[s])??n)!==n){++s;continue}for(;++s<t.length&&(e.get(t[s])??n)===n;)e.get(i.at(-1))!==n&&(i[i.length-1]+=t[s])}return i},Sk=t=>t>=19968&&t<=40959||t>=13312&&t<=19903||t>=131072&&t<=173791||t>=173824&&t<=177983||t>=177984&&t<=178207||t>=178208&&t<=183983||t>=63744&&t<=64255||t>=194560&&t<=195103,Ak=t=>Number.isInteger(t)||typeof t=="bigint",Ek=t=>{let e=0;for(let n of t)++e;return e},Tk=t=>vg(t.toLowerCase()),Kt=(...t)=>Array.prototype.concat.apply([],t),Oh=t=>new Map(Object.entries(t)),Mk=(t,e)=>{let n=[],i=0;for(let s of t.matchAll(e)){let r=s[0];i<s.index&&n.push(t.slice(i,s.index)),r.length>0&&n.push(r),i=s.index+r.length}return i<t.length&&n.push(t.slice(i)),n},vg=t=>t.replace(/\p{M}/gu,""),ig=(t,e,n=[])=>{if(!t||Array.isArray(t)||typeof t!="object")return`${e} must be a valid object`;for(let i of n)if(!(i in t))return`${e} must contain a "${i}" property`;return null},Fk=t=>t.match(/\S+/g)||[],Rk=class{constructor(){let t=function(...e){return t._call(...e)};return Object.setPrototypeOf(t,new.target.prototype)}},Ws=Rk,Ck=class extends Ws{constructor(t){super(),this.config=t}_call(t){return this.normalize(t)}},mn=Ck,Pk=class extends mn{tokenize_chinese_chars(t){let e=[];for(let n=0;n<t.length;++n){let i=t[n],s=i.charCodeAt(0);Sk(s)?(e.push(" "),e.push(i),e.push(" ")):e.push(i)}return e.join("")}strip_accents(t){return t.normalize("NFD").replace(/\p{Mn}/gu,"")}is_control(t){switch(t){case"	":case`
`:case"\r":return!1;default:return/^\p{Cc}|\p{Cf}|\p{Co}|\p{Cs}$/u.test(t)}}clean_text(t){let e=[];for(let n of t){let i=n.charCodeAt(0);i===0||i===65533||this.is_control(n)||(/^\s$/.test(n)?e.push(" "):e.push(n))}return e.join("")}normalize(t){return this.config.clean_text&&(t=this.clean_text(t)),this.config.handle_chinese_chars&&(t=this.tokenize_chinese_chars(t)),this.config.lowercase?(t=t.toLowerCase(),this.config.strip_accents!==!1&&(t=this.strip_accents(t))):this.config.strip_accents&&(t=this.strip_accents(t)),t}},qk=Pk,Nk=class extends mn{constructor(t){super(t),this.charsmap=t.precompiled_charsmap??null}normalize(t){return t=t.replace(/[\u0001-\u0008\u000B\u000E-\u001F\u007F\u008F\u009F]/gm,""),t=t.replace(/[\u0009\u000A\u000C\u000D\u00A0\u1680\u2000-\u200F\u2028\u2029\u202F\u205F\u2581\u3000\uFEFF\uFFFD]/gm," "),t.includes("\uFF5E")?t=t.split("\uFF5E").map(n=>n.normalize("NFKC")).join("\uFF5E"):t=t.normalize("NFKC"),t}},Ok=Nk,Bk=class extends mn{constructor(t){super(t),this.normalizers=(t.normalizers??[]).map(e=>yg(e))}normalize(t){return this.normalizers.reduce((e,n)=>n?n.normalize(e):e,t)}},Dk=Bk,Ik=class extends mn{constructor(t){super(t),this.pattern=aa(this.config.pattern??{})}normalize(t){return this.pattern===null?t:t.replaceAll(this.pattern,this.config.content??"")}},Lk=Ik,zk=class extends mn{constructor(){super(...arguments),this.form="NFC"}normalize(t){return t=t.normalize(this.form),t}},ua=zk,Kk=class extends ua{constructor(){super(...arguments),this.form="NFC"}},Gk=Kk,jk=class extends ua{constructor(){super(...arguments),this.form="NFD"}},Uk=jk,Wk=class extends ua{constructor(){super(...arguments),this.form="NFKC"}},Hk=Wk,Qk=class extends ua{constructor(){super(...arguments),this.form="NFKD"}},Vk=Qk,Xk=class extends mn{normalize(t){return this.config.strip_left&&this.config.strip_right?t=t.trim():(this.config.strip_left&&(t=t.trimStart()),this.config.strip_right&&(t=t.trimEnd())),t}},Yk=Xk,Jk=class extends mn{normalize(t){return vg(t)}},Zk=Jk,e1=class extends mn{normalize(t){return t.toLowerCase()}},t1=e1,n1=class extends mn{normalize(t){return t=this.config.prepend+t,t}},i1=n1;function s1(t){if(t===null)return null;switch(t.type){case"BertNormalizer":return new qk(t);case"Precompiled":return new Ok(t);case"Sequence":return new Dk(t);case"Replace":return new Lk(t);case"NFC":return new Gk(t);case"NFD":return new Uk(t);case"NFKC":return new Hk(t);case"NFKD":return new Vk(t);case"Strip":return new Yk(t);case"StripAccents":return new Zk(t);case"Lowercase":return new t1(t);case"Prepend":return new i1(t);default:throw new Error(`Unknown Normalizer type: ${t.type}`)}}var yg=s1,r1=class extends Ws{pre_tokenize(t,e){return(Array.isArray(t)?t.map(n=>this.pre_tokenize_text(n,e)):this.pre_tokenize_text(t,e)).flat()}_call(t,e){return this.pre_tokenize(t,e)}},Gt=r1,bg=(()=>{let t=[...Array.from({length:94},(s,r)=>r+33),...Array.from({length:12},(s,r)=>r+161),...Array.from({length:82},(s,r)=>r+174)],e=t.slice(),n=0;for(let s=0;s<256;++s)t.includes(s)||(t.push(s),e.push(256+n),n+=1);let i=e.map(s=>String.fromCharCode(s));return Object.fromEntries(t.map((s,r)=>[s,i[r]]))})(),o1=t=>Object.fromEntries(Object.entries(t).map(([e,n])=>[n,e])),a1=o1(bg),oa="\\p{P}\\u0021-\\u002F\\u003A-\\u0040\\u005B-\\u0060\\u007B-\\u007E",u1=class extends Gt{constructor(t){super(),this.config=t,this.add_prefix_space=this.config.add_prefix_space??!1,this.trim_offsets=this.config.trim_offsets??!1,this.use_regex=this.config.use_regex??!0,this.pattern=/'s|'t|'re|'ve|'m|'ll|'d| ?\p{L}+| ?\p{N}+| ?[^\s\p{L}\p{N}]+|\s+(?!\S)|\s+/gu,this.byte_encoder=bg,this.text_encoder=new TextEncoder}pre_tokenize_text(t,e){return this.add_prefix_space&&!t.startsWith(" ")&&(t=" "+t),(this.use_regex?t.match(this.pattern)||[]:[t]).map(i=>Array.from(this.text_encoder.encode(i),s=>this.byte_encoder[s]).join(""))}},c1=u1,l1=class extends Gt{pre_tokenize_text(t,e){return t.match(/\w+|[^\w\s]+/g)||[]}},h1=l1,f1=class extends Gt{constructor(t){super(),this.replacement=t.replacement??"\u2581",this.str_rep=t.str_rep||this.replacement,this.prepend_scheme=t.prepend_scheme??"always"}pre_tokenize_text(t,e){let{section_index:n=void 0}=e??{},i=t.replaceAll(" ",this.str_rep);return!i.startsWith(this.replacement)&&(this.prepend_scheme==="always"||this.prepend_scheme==="first"&&n===0)&&(i=this.str_rep+i),[i]}},p1=f1,d1=class extends Gt{constructor(t){super(),this.config=t,this.pattern=aa(this.config.pattern??{},this.config.invert??!0)}pre_tokenize_text(t){return this.pattern===null?[]:this.config.invert?(t.match(this.pattern)||[]).filter(e=>e):this.config.behavior?.toLowerCase()==="removed"?t.split(this.pattern).filter(e=>e):Mk(t,this.pattern)}},m1=d1,g1=class extends Gt{constructor(t){super(),this.config=t,this.pattern=new RegExp(`[^${oa}]+|[${oa}]+`,"gu")}pre_tokenize_text(t){return t.match(this.pattern)||[]}},w1=g1,x1=class extends Gt{constructor(t){super(),this.config=t;let e=`[^\\d]+|\\d${this.config.individual_digits?"":"+"}`;this.pattern=new RegExp(e,"gu")}pre_tokenize_text(t){return t.match(this.pattern)||[]}},v1=x1,y1=class extends Gt{constructor(){super(),this.pattern=new RegExp(`[^\\s${oa}]+|[${oa}]`,"gu")}pre_tokenize_text(t,e){return t.trim().match(this.pattern)||[]}},b1=y1,k1=class extends Gt{constructor(t){super(),this.config=t,this.pattern=aa(this.config.pattern??{}),this.content=this.config.content??""}pre_tokenize_text(t){return this.pattern===null?[t]:[t.replaceAll(this.pattern,this.config.content??"")]}},_1=k1,$1=class extends Gt{constructor(t){super(),this.tokenizers=(t.pretokenizers??[]).map(e=>kg(e))}pre_tokenize_text(t,e){return this.tokenizers.reduce((n,i)=>i?i.pre_tokenize(n,e):n,[t])}},S1=$1,A1=class extends Gt{pre_tokenize_text(t){return Fk(t)}},E1=A1,T1=class extends Gt{constructor(t){super(),this.config=t,this._length=t.length}pre_tokenize_text(t){let e=[];for(let n=0;n<t.length;n+=this._length)e.push(t.slice(n,n+this._length));return e}},M1=T1;function F1(t){if(t===null)return null;switch(t.type){case"BertPreTokenizer":return new b1;case"Sequence":return new S1(t);case"Whitespace":return new h1;case"WhitespaceSplit":return new E1;case"Metaspace":return new p1(t);case"ByteLevel":return new c1(t);case"Split":return new m1(t);case"Punctuation":return new w1(t);case"Digits":return new v1(t);case"Replace":return new _1(t);case"FixedLength":return new M1(t);default:throw new Error(`Unknown PreTokenizer type: ${t.type}`)}}var kg=F1,R1=class extends Ws{constructor(t){super(),this.config=t,this.vocab=[],this.tokens_to_ids=new Map,this.unk_token_id=void 0,this.unk_token=void 0,this.end_of_word_suffix=void 0,this.fuse_unk=this.config.fuse_unk??!1}_call(t){let e=this.encode(t);return this.fuse_unk&&(e=$k(e,this.tokens_to_ids,this.unk_token_id)),e}},ca=R1,C1=class extends ca{constructor(t){super(t),this.max_input_chars_per_word=100,this.tokens_to_ids=Oh(t.vocab),this.unk_token_id=this.tokens_to_ids.get(t.unk_token),this.unk_token=t.unk_token,this.max_input_chars_per_word=t.max_input_chars_per_word??100,this.vocab=new Array(this.tokens_to_ids.size);for(let[e,n]of this.tokens_to_ids)this.vocab[n]=e}encode(t){let e=[];for(let n of t){let i=[...n];if(i.length>this.max_input_chars_per_word){e.push(this.unk_token);continue}let s=!1,r=0,o=[];for(;r<i.length;){let a=i.length,u=null;for(;r<a;){let c=i.slice(r,a).join("");if(r>0&&(c=this.config.continuing_subword_prefix+c),this.tokens_to_ids.has(c)){u=c;break}--a}if(u===null){s=!0;break}o.push(u),r=a}s?e.push(this.unk_token):e.push(...o)}return e}},sg=C1,rg=class _g{constructor(e,n){this.is_leaf=e,this.children=n}static default(){return new _g(!1,new Map)}},P1=class{constructor(){this.root=rg.default()}extend(t){for(let e of t)this.push(e)}push(t){let e=this.root;for(let n of t){let i=e.children.get(n);i===void 0&&(i=rg.default(),e.children.set(n,i)),e=i}e.is_leaf=!0}*common_prefix_search(t,e=0){let n=this.root;if(n===void 0)return;let i="";for(let s=e;s<t.length;++s){let r=t[s];if(i+=r,n=n.children.get(r),n===void 0)return;n.is_leaf&&(yield i)}}},q1=P1,Ph=class $g{constructor(e,n,i,s,r){this.token_id=e,this.node_id=n,this.pos=i,this.length=s,this.score=r,this.prev=null,this.backtrace_score=0}clone(){let e=new $g(this.token_id,this.node_id,this.pos,this.length,this.score);return e.prev=this.prev,e.backtrace_score=this.backtrace_score,e}},N1=class{constructor(t,e,n){this.chars=Array.from(t),this.len=this.chars.length,this.bos_token_id=e,this.eos_token_id=n,this.nodes=[],this.begin_nodes=Array.from({length:this.len+1},()=>[]),this.end_nodes=Array.from({length:this.len+1},()=>[]);let i=new Ph(this.bos_token_id??0,0,0,0,0),s=new Ph(this.eos_token_id??0,1,this.len,0,0);this.nodes.push(i.clone()),this.nodes.push(s.clone()),this.begin_nodes[this.len].push(s),this.end_nodes[0].push(i)}insert(t,e,n,i){let s=this.nodes.length,r=new Ph(i,s,t,e,n);this.begin_nodes[t].push(r),this.end_nodes[t+e].push(r),this.nodes.push(r)}viterbi(){let t=this.len,e=0;for(;e<=t;){if(this.begin_nodes[e].length==0)return[];for(let o of this.begin_nodes[e]){o.prev=null;let a=0,u=null;for(let c of this.end_nodes[e]){let h=c.backtrace_score+o.score;(u===null||h>a)&&(u=c.clone(),a=h)}if(u!==null)o.prev=u,o.backtrace_score=a;else return[]}++e}let n=[],s=this.begin_nodes[t][0].prev;if(s===null)return[];let r=s.clone();for(;r.prev!==null;)n.push(r.clone()),r=r.clone().prev.clone();return n.reverse(),n}piece(t){return this.chars.slice(t.pos,t.pos+t.length).join("")}tokens(){return this.viterbi().map(e=>this.piece(e))}token_ids(){return this.viterbi().map(e=>e.token_id)}},O1=N1;function B1(t){if(t.length===0)throw new Error("Array must not be empty");let e=t[0],n=0;for(let i=1;i<t.length;++i)t[i]<e&&(e=t[i],n=i);return[e,n]}var D1=class extends ca{constructor(t,e){super(t);let n=t.vocab.length;this.vocab=new Array(n),this.scores=new Array(n);for(let i=0;i<n;++i)[this.vocab[i],this.scores[i]]=t.vocab[i];this.unk_token_id=t.unk_id,this.unk_token=this.vocab[t.unk_id],this.tokens_to_ids=new Map(this.vocab.map((i,s)=>[i,s])),this.bos_token=" ",this.bos_token_id=this.tokens_to_ids.get(this.bos_token),this.eos_token=e,this.eos_token_id=this.tokens_to_ids.get(this.eos_token),this.unk_token=this.vocab[this.unk_token_id],this.min_score=B1(this.scores)[0],this.unk_score=this.min_score-10,this.scores[this.unk_token_id]=this.unk_score,this.trie=new q1,this.trie.extend(this.vocab),this.fuse_unk=!0}populate_nodes(t){let e=t.chars,n=1,i=0;for(;i<e.length;){let s=!1,r=this.trie.common_prefix_search(e,i);for(let o of r){let a=this.tokens_to_ids.get(o),u=this.scores[a],c=Ek(o);t.insert(i,c,u,a),!s&&c===n&&(s=!0)}s||t.insert(i,n,this.unk_score,this.unk_token_id),i+=n}}tokenize(t){let e=new O1(t,this.bos_token_id,this.eos_token_id);return this.populate_nodes(e),e.tokens()}encode(t){let e=[];for(let n of t){let i=this.tokenize(n);e.push(...i)}return e}},og=D1,I1=class{constructor(t=(n,i)=>n>i,e=1/0){this._heap=[],this._comparator=t,this._max_size=e}get size(){return this._heap.length}is_empty(){return this.size===0}peek(){return this._heap[0]}push(...t){return this.extend(t)}extend(t){for(let e of t)if(this.size<this._max_size)this._heap.push(e),this._sift_up();else{let n=this._smallest();this._comparator(e,this._heap[n])&&(this._heap[n]=e,this._sift_up_from(n))}return this.size}pop(){let t=this.peek(),e=this.size-1;return e>0&&this._swap(0,e),this._heap.pop(),this._sift_down(),t}replace(t){let e=this.peek();return this._heap[0]=t,this._sift_down(),e}_parent(t){return(t+1>>>1)-1}_left(t){return(t<<1)+1}_right(t){return t+1<<1}_greater(t,e){return this._comparator(this._heap[t],this._heap[e])}_swap(t,e){let n=this._heap[t];this._heap[t]=this._heap[e],this._heap[e]=n}_sift_up(){this._sift_up_from(this.size-1)}_sift_up_from(t){for(;t>0&&this._greater(t,this._parent(t));)this._swap(t,this._parent(t)),t=this._parent(t)}_sift_down(){let t=0;for(;this._left(t)<this.size&&this._greater(this._left(t),t)||this._right(t)<this.size&&this._greater(this._right(t),t);){let e=this._right(t)<this.size&&this._greater(this._right(t),this._left(t))?this._right(t):this._left(t);this._swap(t,e),t=e}}_smallest(){return 2**Math.floor(Math.log2(this.size))-1}},L1=I1,z1=class{constructor(t){this.capacity=t,this.cache=new Map}get(t){if(!this.cache.has(t))return;let e=this.cache.get(t);return this.cache.delete(t),this.cache.set(t,e),e}put(t,e){this.cache.has(t)&&this.cache.delete(t),this.cache.set(t,e),this.cache.size>this.capacity&&this.cache.delete(this.cache.keys().next().value)}clear(){this.cache.clear()}},K1=z1,G1=class extends ca{constructor(t){super(t),this.tokens_to_ids=Oh(t.vocab),this.unk_token_id=this.tokens_to_ids.get(t.unk_token),this.unk_token=t.unk_token,this.vocab=new Array(this.tokens_to_ids.size);for(let[n,i]of this.tokens_to_ids)this.vocab[i]=n;let e=Array.isArray(t.merges[0]);this.merges=e?t.merges:t.merges.map(n=>n.split(" ",2)),this.bpe_ranks=new Map(this.merges.map((n,i)=>[JSON.stringify(n),i])),this.end_of_word_suffix=t.end_of_word_suffix,this.continuing_subword_suffix=t.continuing_subword_suffix??null,this.byte_fallback=this.config.byte_fallback??!1,this.byte_fallback&&(this.text_encoder=new TextEncoder),this.ignore_merges=this.config.ignore_merges??!1,this.max_length_to_cache=256,this.cache_capacity=1e4,this.cache=new K1(this.cache_capacity)}clear_cache(){this.cache.clear()}bpe(t){if(t.length===0)return[];let e=this.cache.get(t);if(e!==void 0)return e;let n=Array.from(t);this.end_of_word_suffix&&(n[n.length-1]+=this.end_of_word_suffix);let i=[];if(n.length>1){let s=new L1((a,u)=>a.score<u.score),r={token:n[0],bias:0,prev:null,next:null},o=r;for(let a=1;a<n.length;++a){let u={bias:a/n.length,token:n[a],prev:o,next:null};o.next=u,this.add_node(s,o),o=u}for(;!s.is_empty();){let a=s.pop();if(a.deleted||!a.next||a.next.deleted)continue;if(a.deleted=!0,a.next.deleted=!0,a.prev){let c={...a.prev};a.prev.deleted=!0,a.prev=c,c.prev?c.prev.next=c:r=c}let u={token:a.token+a.next.token,bias:a.bias,prev:a.prev,next:a.next.next};u.prev?(u.prev.next=u,this.add_node(s,u.prev)):r=u,u.next&&(u.next.prev=u,this.add_node(s,u))}for(let a=r;a!==null;a=a.next)i.push(a.token)}else i=n;if(this.continuing_subword_suffix)for(let s=0;s<i.length-1;++s)i[s]+=this.continuing_subword_suffix;return t.length<this.max_length_to_cache&&this.cache.put(t,i),i}add_node(t,e){let n=this.bpe_ranks.get(JSON.stringify([e.token,e.next.token]));n!==void 0&&(e.score=n+e.bias,t.push(e))}encode(t){let e=[];for(let n of t){if(this.ignore_merges&&this.tokens_to_ids.has(n)){e.push(n);continue}let i=this.bpe(n);for(let s of i)if(this.tokens_to_ids.has(s))e.push(s);else if(this.byte_fallback){let r=Array.from(this.text_encoder.encode(s)).map(o=>`<0x${o.toString(16).toUpperCase().padStart(2,"0")}>`);r.every(o=>this.tokens_to_ids.has(o))?e.push(...r):this.unk_token!=null&&e.push(this.unk_token)}else this.unk_token!=null&&e.push(this.unk_token)}return e}},ag=G1,j1=class extends ca{constructor(t,e){super(t);let n=t.vocab;this.tokens_to_ids=Oh(e.target_lang?n[e.target_lang]:n),this.bos_token=e.bos_token,this.bos_token_id=this.tokens_to_ids.get(this.bos_token),this.eos_token=e.eos_token,this.eos_token_id=this.tokens_to_ids.get(this.eos_token),this.pad_token=e.pad_token,this.pad_token_id=this.tokens_to_ids.get(this.pad_token),this.unk_token=e.unk_token,this.unk_token_id=this.tokens_to_ids.get(this.unk_token),this.vocab=new Array(this.tokens_to_ids.size);for(let[i,s]of this.tokens_to_ids)this.vocab[s]=i}encode(t){return t}},U1=j1;function W1(t,e){switch(t.type){case"WordPiece":return new sg(t);case"Unigram":return new og(t,e.eos_token);case"BPE":return new ag(t);default:if(t.vocab)return Array.isArray(t.vocab)?new og(t,e.eos_token):Object.hasOwn(t,"continuing_subword_prefix")&&Object.hasOwn(t,"unk_token")?Object.hasOwn(t,"merges")?new ag(t):new sg(t):new U1(t,{target_lang:e.target_lang,bos_token:e.bos_token,eos_token:e.eos_token,pad_token:e.pad_token,unk_token:e.unk_token});throw new Error(`Unknown TokenizerModel type: ${t?.type}`)}}var H1=W1,Q1=class extends Ws{constructor(t){super(),this.config=t}_call(t,...e){return this.post_process(t,...e)}},Hs=Q1,V1=class extends Hs{post_process(t,e=null,n=!0){let i=e===null?this.config.single:this.config.pair,s=[],r=[];for(let o of i)"SpecialToken"in o?n&&(s.push(o.SpecialToken.id),r.push(o.SpecialToken.type_id)):"Sequence"in o&&(o.Sequence.id==="A"?(s=Kt(s,t),r=Kt(r,new Array(t.length).fill(o.Sequence.type_id))):o.Sequence.id==="B"&&(s=Kt(s,e),r=Kt(r,new Array(e.length).fill(o.Sequence.type_id))));return{tokens:s,token_type_ids:r}}},X1=V1,Y1=class extends Hs{post_process(t,e=null){return{tokens:t,tokens_pair:e}}},J1=Y1,Z1=class extends Hs{constructor(t){super(t),this.sep=t.sep,this.cls=t.cls}post_process(t,e=null,n=!0){n&&(t=Kt([this.cls[0]],t,[this.sep[0]]));let i=new Array(t.length).fill(0);if(e){let s=[],r=n?[this.sep[0]]:[];t=Kt(t,s,e,r),i=Kt(i,new Array(e.length+s.length+r.length).fill(1))}return{tokens:t,token_type_ids:i}}},e_=Z1,t_=class extends Hs{constructor(t){super(t),this.sep=t.sep,this.cls=t.cls}post_process(t,e,n=!0){n&&(t=Kt([this.cls[0]],t,[this.sep[0]]));let i=new Array(t.length).fill(0);if(e){let s=n?[this.sep[0]]:[],r=n?[this.sep[0]]:[];t=Kt(t,s,e,r),i=Kt(i,new Array(e.length+s.length+r.length).fill(1))}return{tokens:t,token_type_ids:i}}},n_=t_,i_=class extends Hs{constructor(t){super(t),this.processors=(t.processors??[]).map(e=>Sg(e))}post_process(t,e=null,n=!0){let i={tokens:t,tokens_pair:e};for(let s of this.processors)i=s.post_process(i.tokens,i.tokens_pair,n);return i}},s_=i_;function r_(t){if(t===null)return null;switch(t.type){case"TemplateProcessing":return new X1(t);case"ByteLevel":return new J1(t);case"BertProcessing":return new e_(t);case"RobertaProcessing":return new n_(t);case"Sequence":return new s_(t);default:throw new Error(`Unknown PostProcessor type: ${t.type}`)}}var Sg=r_,o_=class extends Ws{constructor(t){super(),this.config=t,this.added_tokens=[],this.end_of_word_suffix=null,this.trim_offsets="trim_offsets"in t?t.trim_offsets:!1}_call(t){return this.decode(t)}decode(t){return this.decode_chain(t).join("")}},Zt=o_,a_=class extends Zt{constructor(t){super(t),this.byte_decoder=a1,this.text_decoder=new TextDecoder("utf-8",{fatal:!1,ignoreBOM:!0}),this.end_of_word_suffix=null}convert_tokens_to_string(t){let e=t.join(""),n=new Uint8Array([...e].map(i=>this.byte_decoder[i]));return this.text_decoder.decode(n)}decode_chain(t){let e=[],n=[];for(let i of t)this.added_tokens.find(s=>s.content===i)!==void 0?(n.length>0&&(e.push(this.convert_tokens_to_string(n)),n=[]),e.push(i)):n.push(i);return n.length>0&&e.push(this.convert_tokens_to_string(n)),e}},u_=a_,c_=class extends Zt{constructor(t){super(t),this.cleanup=t.cleanup}decode_chain(t){return t.map((e,n)=>{if(n!==0){let i=this.config.prefix;i&&e.startsWith(i)?e=e.replace(i,""):e=" "+e}return this.cleanup&&(e=qh(e)),e})}},l_=c_,h_=class extends Zt{constructor(t){super(t),this.replacement=t.replacement??"\u2581"}decode_chain(t){let e=[];for(let n=0;n<t.length;++n){let i=t[n].replaceAll(this.replacement," ");n==0&&i.startsWith(" ")&&(i=i.substring(1)),e.push(i)}return e}},f_=h_,p_=class extends Zt{constructor(t){super(t),this.suffix=t.suffix??""}decode_chain(t){return t.map((e,n)=>e.replaceAll(this.suffix,n===t.length-1?"":" "))}},d_=p_,m_=class extends Zt{constructor(t){super(t),this.pad_token=t.pad_token??"",this.word_delimiter_token=t.word_delimiter_token??"",this.cleanup=t.cleanup}convert_tokens_to_string(t){if(t.length===0)return"";let e=[t[0]];for(let s=1;s<t.length;++s)t[s]!==e.at(-1)&&e.push(t[s]);let i=e.filter(s=>s!==this.pad_token).join("");return this.cleanup&&(i=qh(i).replaceAll(this.word_delimiter_token," ").trim()),i}decode_chain(t){return[this.convert_tokens_to_string(t)]}},g_=m_,w_=class extends Zt{constructor(t){super(t),this.decoders=(t.decoders??[]).map(e=>Ag(e))}decode_chain(t){return this.decoders.reduce((e,n)=>n.decode_chain(e),t)}},x_=w_,v_=class extends Zt{constructor(t){super(t),this.pattern=aa(this.config.pattern)}decode_chain(t){let e=this.config.content??"",n=this.pattern;return n===null?t:t.map(i=>i.replaceAll(n,e))}},y_=v_,b_=class extends Zt{decode_chain(t){return[t.join("")]}},k_=b_,__=class extends Zt{constructor(t){super(t),this.content=t.content??"",this.start=t.start??0,this.stop=t.stop??0}decode_chain(t){return t.map(e=>{let n=0;for(let s=0;s<this.start&&e[s]===this.content;++s){n=s+1;continue}let i=e.length;for(let s=0;s<this.stop;++s){let r=e.length-s-1;if(e[r]===this.content){i=r;continue}else break}return e.slice(n,i)})}},$_=__,S_=class extends Zt{constructor(t){super(t),this.text_decoder=new TextDecoder}decode_chain(t){let e=[],n=[];for(let i of t){let s=null;if(i.length===6&&i.startsWith("<0x")&&i.endsWith(">")){let r=parseInt(i.slice(3,5),16);isNaN(r)||(s=r)}if(s!==null)n.push(s);else{if(n.length>0){let r=this.text_decoder.decode(Uint8Array.from(n));e.push(r),n=[]}e.push(i)}}if(n.length>0){let i=this.text_decoder.decode(Uint8Array.from(n));e.push(i),n=[]}return e}},A_=S_;function E_(t){if(t===null)return null;switch(t.type){case"ByteLevel":return new u_(t);case"WordPiece":return new l_(t);case"Metaspace":return new f_(t);case"BPEDecoder":return new d_(t);case"CTC":return new g_(t);case"Sequence":return new x_(t);case"Replace":return new y_(t);case"Fuse":return new k_(t);case"Strip":return new $_(t);case"ByteFallback":return new A_(t);default:throw new Error(`Unknown Decoder type: ${t.type}`)}}var Ag=E_,T_=class{constructor(t,e){let n=ig(t,"Tokenizer",["model","decoder","post_processor","pre_tokenizer","normalizer"]);if(n)throw new Error(n);let i=ig(e,"Config");if(i)throw new Error(i);this.tokenizer=t,this.config=e,this.normalizer=yg(this.tokenizer.normalizer),this.pre_tokenizer=kg(this.tokenizer.pre_tokenizer),this.model=H1(this.tokenizer.model,this.config),this.post_processor=Sg(this.tokenizer.post_processor),this.decoder=Ag(this.tokenizer.decoder),this.special_tokens=[],this.all_special_ids=[],this.added_tokens=[];let s=[],r=[];this.added_tokens_map=new Map;for(let o of this.tokenizer.added_tokens){let a=new rk(o);if(this.added_tokens.push(a),this.model.tokens_to_ids.set(a.content,a.id),this.model.vocab[a.id]=a.content,a.special&&(this.special_tokens.push(a.content),this.all_special_ids.push(a.id)),this.added_tokens_map.set(a.content,a),a.normalized&&this.normalizer!==null){let u=this.normalizer(a.content);r.push(u),this.added_tokens_map.set(u,a)}else s.push(a.content)}(this.config.additional_special_tokens??[]).forEach(o=>{this.special_tokens.includes(o)||this.special_tokens.push(o)}),this.decoder&&(this.decoder.added_tokens=this.added_tokens,this.decoder.end_of_word_suffix=this.model.end_of_word_suffix),this.splitter_unnormalized=new Jm(s),this.splitter_normalized=new Jm(r),this.remove_space=this.config.remove_space,this.clean_up_tokenization_spaces=this.config.clean_up_tokenization_spaces??!0,this.do_lowercase_and_remove_accent=this.config.do_lowercase_and_remove_accent??!1}encode(t,{text_pair:e=null,add_special_tokens:n=!0,return_token_type_ids:i=null}={}){let{tokens:s,token_type_ids:r}=this.tokenize_helper(t,{text_pair:e,add_special_tokens:n}),o=s.map(u=>this.added_tokens_map.get(u)?.id??this.model.tokens_to_ids.get(u)??this.model.unk_token_id),a={ids:o,tokens:s,attention_mask:new Array(o.length).fill(1)};return i&&r&&(a.token_type_ids=r),a}decode(t,e={}){if(!Array.isArray(t)||t.length===0||!Ak(t[0]))throw Error("token_ids must be a non-empty array of integers.");let n=t.map(s=>this.model.vocab[Number(s)]??this.model.unk_token);e.skip_special_tokens&&(n=n.filter(s=>!this.special_tokens.includes(s)));let i=this.decoder?this.decoder(n):n.join(" ");return this.decoder&&this.decoder.end_of_word_suffix&&(i=i.replaceAll(this.decoder.end_of_word_suffix," "),e.skip_special_tokens&&(i=i.trim())),(e.clean_up_tokenization_spaces??this.clean_up_tokenization_spaces)&&(i=qh(i)),i}tokenize(t,{text_pair:e=null,add_special_tokens:n=!1}={}){return this.tokenize_helper(t,{text_pair:e,add_special_tokens:n}).tokens}encode_text(t){if(t===null)return null;let e=this.splitter_unnormalized.split(t);return e.forEach((n,i)=>{let s=this.added_tokens_map.get(n);s&&(s.lstrip&&i>0&&(e[i-1]=e[i-1].trimEnd()),s.rstrip&&i<e.length-1&&(e[i+1]=e[i+1].trimStart()))}),e.flatMap((n,i)=>{if(n.length===0)return[];if(this.added_tokens_map.has(n))return[n];if(this.remove_space===!0&&(n=n.trim().split(/\s+/).join(" ")),this.do_lowercase_and_remove_accent&&(n=Tk(n)),this.normalizer!==null&&(n=this.normalizer(n)),n.length===0)return[];let s=this.splitter_normalized.split(n);return s.forEach((r,o)=>{let a=this.added_tokens_map.get(r);a&&(a.lstrip&&o>0&&(s[o-1]=s[o-1].trimEnd()),a.rstrip&&o<s.length-1&&(s[o+1]=s[o+1].trimStart()))}),s.flatMap(r=>{if(r.length===0)return[];if(this.added_tokens_map.has(r))return[r];let o=this.pre_tokenizer!==null?this.pre_tokenizer(r,{section_index:i}):[r];return this.model(o)})})}tokenize_helper(t,{text_pair:e=null,add_special_tokens:n=!0}){let i=this.encode_text(t),s=this.encode_text(e||null);return this.post_processor?this.post_processor(i,s,n):{tokens:Kt(i??[],s??[])}}token_to_id(t){return this.model.tokens_to_ids.get(t)}id_to_token(t){return this.model.vocab[t]}get_added_tokens_decoder(){let t=new Map;for(let e of this.added_tokens)t.set(e.id,e);return t}get_vocab(t=!0){let e=new Map;for(let n=0;n<this.model.vocab.length;++n){let i=this.model.vocab[n];(t||!this.added_tokens_map.has(i))&&e.set(i,n)}return e}},la=T_;var M_=["<|eot_id|>","<|eot|>","<|im_end|>","<|end|>","<|return|>","<|call|>","<|flush|>","<|calls|>","<end_of_turn>","<|endoftext|>","</s>","<|eom_id|>","<EOT>","_<EOT>","[EOT]","[EOS]","<|end_of_text|>","<end_of_utterance>","<eos>","<turn|>","<|tool_response>","<\uFF5Cend\u2581of\u2581sentence\uFF5C>","[e~[","<|ifm|im_end|>"],F_=["<|fim_pad|>","<fim-pad>","<fim_pad>","<PAD>","[PAD]"],R_=["<|fim_repo|>","<|repo_name|>","<fim-repo>","<REPO>","<reponame>"],C_=["<|file_sep|>","<|plamo:file_separator|>"];function Eg(t){let e=i=>{let s=t.get(`tokenizer.ggml.${i}_token_id`);return typeof s=="number"?s:void 0},n={};for(let[i,s]of[["eos","eos"],["eot","eot"],["eom","eom"],["fimPad","fim_pad"],["fimRep","fim_rep"],["fimSep","fim_sep"]]){let r=e(s);r!==void 0&&(n[i]=r)}return n}function Tg(t){let e=t.tokenizerJson,n=e.added_tokens??[],i=t.nameOf(t.tokenizerConfig.eos_token)??t.nameOf(t.tokenizerConfig.sep_token),s,r=e.post_processor;for(let l of r?r.processors??[r]:[]){let f=l;if(f.type!=="TemplateProcessing"||!Array.isArray(f.single)||f.single.length<=1)continue;let p=f.single[f.single.length-1]?.SpecialToken?.id;typeof p=="string"&&p!==i&&(s??=i,i=p)}let o=l=>l===void 0?void 0:n.find(f=>f.content===l)?.id,a={},u=o(i),c=t.modelConfig?.eos_token_id??t.modelConfig?.text_config?.eos_token_id;u!==void 0?a.eos=u:typeof c=="number"&&Number.isInteger(c)&&c>=0&&(a.eos=c);let h=o(s);return h!==void 0&&(a.eot=h),a}function Mg(t,e){let n=u=>{for(let c of u){let h=e.tokenToId(c);if(h!==void 0)return h}},i=new Set;for(let u of[t.fimPad??n(F_),t.fimRep??n(R_),t.fimSep??n(C_)])u!==void 0&&i.add(u);for(let u of M_){let c=e.tokenToId(u);c!==void 0&&i.add(c)}for(let u of[t.eos,t.eot,t.eom])u!==void 0&&u>=0&&i.add(u);let s=u=>e.idToToken(u),r=new Map([...i].map(u=>[s(u),u])),o=r.has("<|call|>")||r.has("<|calls|>");return r.has("<|end|>")&&(r.has("<|return|>")&&o||o&&r.has("<|flush|>"))&&i.delete(r.get("<|end|>")),(e.tokenToId('<rfl:parameter name="')!==void 0||r.has("<|tool_response>")||r.has("<|plamo:eos|>"))&&r.has("</s>")&&i.delete(r.get("</s>")),i}var P_={bos_token:"<|startoftext|>",eos_token:"<|im_end|>",pad_token:"<|pad|>"},q_=(()=>{let t=i=>i>=33&&i<=126||i>=161&&i<=172||i>=174&&i<=255,e=new Map,n=256;for(let i=0;i<256;i++)e.set(String.fromCodePoint(t(i)?i:n++),i);return e})();function N_(t){let e=t;return{decoder:e.decoder,pre_tokenizer:e.pre_tokenizer,added_tokens:e.added_tokens,model:{type:e.model?.type,vocab:e.model?.vocab}}}function Cg(t){let e=t.tokenizerConfig??{},n=zo(e,t.chatTemplate);if(n===void 0)throw new Error("No chat template.");let i=new la(t.tokenizerJson,{...e,clean_up_tokenization_spaces:!1}),s=new Ym(n),r=n.includes("<think>"),o=O_(n),a=o==="lfm2"||r,u=t.tokenizerJson.added_tokens??[],c=new Set(u.filter(G=>G.special).map(G=>G.id)),h=i.model?.vocab.length??0,l={...P_};for(let[G,H]of Object.entries(e)){let J=G.endsWith("_token")?Fg(H):void 0;J!==void 0&&(l[G]=J)}let f=G=>G===void 0?null:i.token_to_id(G)??null,p=G=>{let H=f(l[G]);if(H===null)throw new Error(`The tokenizer has no ${G}.`);return H},d={bos:f(l.bos_token),eos:p("eos_token"),pad:p("pad_token"),endOfText:f("<|endoftext|>"),imStart:f("<|im_start|>"),think:f("<think>"),thinkEnd:f("</think>"),toolCall:f("<tool_call>"),toolCallEnd:f("</tool_call>")},m=Mg(t.vocabIds??Tg({tokenizerJson:t.tokenizerJson,tokenizerConfig:e,modelConfig:t.modelConfig,nameOf:Fg}),{tokenToId:G=>i.token_to_id(G),idToToken:G=>i.id_to_token(G)}),g=n.includes("<|tool_list_start|>")&&n.includes("<|tool_list_end|>"),v=g||n.includes("List of tools: ")&&!n.includes("<|tool_list_start|>")?["<|tool_call_start|>","<|tool_call_end|>","<think>","</think>",...g?["<|tool_list_start|>","<|tool_list_end|>"]:[]]:[...r?["<think>","</think>"]:[],...n.includes("<tool_call>")?["<tool_call>","</tool_call>"]:[]],x=new Set;for(let G of v){let H=i.encode(G,{add_special_tokens:!1}).ids;H.length===1&&x.add(H[0])}let k=new Set(["<|channel|>","<|message|>","<|start|>","<|constrain|>"].map(G=>i.token_to_id(G)).filter(G=>G!==void 0)),y=G=>!(c.has(G)||m.has(G))||x.has(G)||k.has(G),b=(G,H)=>G===""?[]:i.encode(G,{add_special_tokens:H?.addSpecialTokens??!0}).ids,S=(G,H)=>{let J=[];for(let te=0;te<G.length;te++){let Y=G[te];i.id_to_token(Y)!==void 0&&J.push(Y)}return J.length===0?"":i.decode(J,{skip_special_tokens:H?.skipSpecialTokens??!1})},$=t.tokenizerJson,T=JSON.stringify([$.decoder??null,$.pre_tokenizer??null]).includes('"type":"ByteLevel"'),O=new Set(u.map(G=>G.id)),L=new TextEncoder,_=G=>{let H=i.id_to_token(G);if(H===void 0)return new Uint8Array(0);if(O.has(G))return L.encode(H);let J=/^<0x([0-9A-Fa-f]{2})>$/.exec(H);if(J)return Uint8Array.of(parseInt(J[1],16));if(!T)return L.encode(S([G]));let te=[];for(let Y of H){let V=q_.get(Y);V!==void 0?te.push(V):te.push(...L.encode(Y))}return Uint8Array.from(te)},E=G=>{let H=[],J="",te=0,Y=G?.special==="preserved",V=Q=>Y?S(Q.filter(y),{skipSpecialTokens:!1}):S(Q,G),W=Q=>{H.push(Q);let oe=V(H);if(oe.length<=J.length||oe.endsWith("\uFFFD"))return"";let ve=oe.startsWith(J)?oe.slice(J.length):oe.slice(I_(oe,J)),ue=H.length-te;return H=H.slice(te),J=V(H),te=ue,ve};return{push:W,pushPiece(Q){let oe=W(Q),ve=Y&&x.has(Q)?i.id_to_token(Q):void 0;return ve!==void 0&&oe.endsWith(ve)?{text:oe,special:ve}:{text:oe}},flush(){let Q=V(H),oe=Q.length>J.length&&Q.startsWith(J)?Q.slice(J.length):"";return H=[],J="",te=0,oe},reset(){H=[],J="",te=0}}},C=(G,H={})=>{let{continueFinalMessage:J,...te}=H,Y=G[G.length-1];if(!J||!Y)return se(G,te);let V=G.slice(0,-1),W=se(V,{...te,addGenerationPrompt:!1}),Q=typeof Y.content=="string"?Y.content:Y.content.flatMap(me=>me.type==="text"?[me.text]:[]).join(`

`),oe=typeof Y.content=="string"?Y.content!=="":Y.content.length>0,ve=Y.reasoning_content??"",ye=(J===!0?ve!==""&&!oe?"reasoning":"content":J)==="content",be;if(o==="lfm2")be=`<|im_start|>assistant
<think>`+ve+(ye?"</think>"+Q:"");else if(o==="qwen3-coder"){if(be=`<|im_start|>assistant
`,r){let me=N();be+=(me?"<think>":`<think>
`)+ve+(ye?me?"</think>":`
</think>

`:"")}ye&&(be+=Q)}else{if(be=F(V,te),r){let me=be.indexOf("<think>");me>=0&&(be=be.slice(0,me)),be+="<think>"+ve+(ye?"</think>":"")}ye&&(be+=Q)}return W+be},F=(G,H)=>{let J=se(G,{...H,addGenerationPrompt:!1}),te=se(G,{...H,addGenerationPrompt:!0}),Y=0;for(;Y<J.length&&Y<te.length&&J[Y]===te[Y];)Y++;return te.slice(Y)},R,N=()=>{if(R===void 0)try{R=F([{role:"user",content:"x"}],{enableThinking:!1}).endsWith("<think></think>")}catch{R=!1}return R},P=(G,H={},J)=>{for(let te=0;te<2;te++)try{return s.render(Rg({messages:G,tools:J??[],bos_token:"",eos_token:"",add_generation_prompt:!0,...H}))}catch{if(te>0||!G.some(Y=>Y.role==="assistant"&&!("reasoning_content"in Y)))return;G=G.map(Y=>Y.role==="assistant"&&!("reasoning_content"in Y)?{...Y,reasoning_content:""}:Y)}},D,M=()=>{if(D)return D;let G="WEBGLLM_PROBE_MARKER",H=P([{role:"user",content:G}]),J=P([{role:"user",content:[{type:"text",text:G}]}]),te=J!==void 0&&J.includes(G)&&!/["']type["']/.test(J),Y=P([{role:"system",content:"System "+G},{role:"user",content:"User message"}]),V={type:"function",function:{name:"tool1",description:"Tool description",parameters:{type:"object",properties:{arg:{type:"string",description:"Arg description"}},required:["arg"]}}},W=ue=>[{role:"user",content:"User message"},{role:"assistant",content:"",tool_calls:ue.map((ye,be)=>({id:`call0000${be+1}`,type:"function",function:ye}))},{role:"tool",content:"Tool response",tool_call_id:"call00001"},{role:"assistant",content:"The tool response was 'tool response'"},{role:"user",content:"User message"}],Q=P(W([{name:"tool1",arguments:{arg:G}}]),{},[V])?.includes(G)??!1,oe=Q?{arg:"value"}:'{"arg": "value"}',ve=P(W([{name:"tool1",arguments:oe},{name:"webgllm_probe_second",arguments:oe}]),{},[V]);return D={objectArguments:Q,parallelToolCalls:ve?.includes("webgllm_probe_second")??!1,systemRole:Y===void 0||Y.includes(G),stringContent:H!==void 0&&(H.includes(G)||!te),typedContent:te},D},I,B=()=>{if(I)return I;let G=V=>P([{role:"user",content:"User message"}],{enable_thinking:!0,reasoning_effort:V,reasoning_strength:V}),H=G("REASONING_EFFORT_UNKNOWN"),J=[],te=[],Y=[];for(let V of["none","minimal","low","medium","high","xhigh","max"]){let W=G(V);if(W===void 0){V!=="none"&&Y.push(V);continue}if(W===H)continue;let Q=te.indexOf(W);Q>=0?J[Q]=V:(te.push(W),J.push(V))}return I={levels:J,rejected:J.length?Y:[]},I},K=G=>{let{stringContent:H,typedContent:J,objectArguments:te}=M(),Y=G.map(V=>J&&!H&&typeof V.content=="string"?{...V,content:[{type:"text",text:V.content}]}:H&&!J&&Array.isArray(V.content)&&V.content.every(W=>W.type==="text")?{...V,content:V.content.map(W=>W.text).join(`
`)}:V).map(V=>(o==="lfm2"&&typeof V.reasoning_content=="string"&&V.reasoning_content&&(V={...V,thinking:V.reasoning_content}),V.tool_calls?.length?{...V,tool_calls:V.tool_calls.map(W=>{let Q=W.function.arguments;if(!te)return typeof Q=="string"?W:{...W,function:{...W.function,arguments:JSON.stringify(Q)}};if(typeof Q!="string")return W;try{return{...W,function:{...W.function,arguments:JSON.parse(Q)}}}catch(oe){throw new TypeError(`Failed to parse tool call arguments as JSON: ${oe.message}`)}})}:V));if(!M().systemRole&&Y[0]?.role==="system"){let[V,W,...Q]=Y;if(!W)Y=[];else{if(typeof V.content!="string"||typeof W.content!="string")throw new TypeError("A system message merged into the next message must be text, as must that message.");Y=[{...W,content:V.content+`
`+W.content},...Q]}}return Y},X=d.bos===null?"":l.bos_token??"",ie=l.eos_token??"",se=(G,H)=>{let{tools:J,enableThinking:te,addGenerationPrompt:Y,preserveThinking:V,reasoningEffort:W,...Q}=H;if(typeof W=="string"){let{levels:ye,rejected:be}=B();if(W==="none"||W==="off")ye.includes(W)?Q.reasoning_effort=W:delete Q.reasoning_effort;else if(W){if(be.includes(W))throw new TypeError(`reasoning_effort "${W}" is not supported by the chat template, supported levels: ${ye.join(", ")}`);Q.reasoning_effort=W}}let oe={messages:K(G),bos_token:X,eos_token:ie,enable_thinking:te??a,...J&&J.length>0&&{tools:J},...D_(new Date),preserve_reasoning:!0,...V!==void 0&&{preserve_thinking:V},...Q};Y&&(oe.add_generation_prompt=!0);let ve={};if(typeof oe.preserve_reasoning=="boolean"){let ye=oe.preserve_reasoning;Object.assign(ve,{preserve_thinking:ye,clear_thinking:!ye,truncate_history_thinking:!ye,drop_thinking:!ye})}typeof oe.reasoning_effort=="string"&&oe.reasoning_effort&&Object.assign(ve,{reasoning_effort:oe.reasoning_effort,reasoning_strength:oe.reasoning_effort});let ue=Rg({...ve,...oe,bos_token:X,eos_token:ie});return s.render(ue)};return{writesParallelToolCalls:()=>M().parallelToolCalls,encode:b,decode:S,createStreamDecoder:E,applyChatTemplate:C,encodeChat:(G,H)=>b(C(G,H),{addSpecialTokens:!1}),tokenToId:G=>i.token_to_id(G),idToToken:G=>i.id_to_token(G),tokenBytes:_,isSpecial:G=>c.has(G),preservedTokens:x,specialTokens:d,endOfGeneration:m,isEndOfGeneration:G=>m.has(G),vocabSize:h,constraintTokenizer:{tokenizerJSON:N_(t.tokenizerJson),eos_token_id:d.eos,...d.bos!==null&&{bos_token_id:d.bos},special_token_ids:[...c]}}}function O_(t){return t.includes("<|tool_list_start|>")&&t.includes("<|tool_list_end|>")||t.includes("List of tools: ")&&!t.includes("<|tool_list_start|>")?"lfm2":t.includes("<tool_call>")&&t.includes("<function=")&&t.includes("<parameter=")&&!t.includes("'<tool_call><function=' ~ tool_call.name ~ '>'")?"qwen3-coder":"auto"}var B_=["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];function D_(t){let e=String(t.getDate()).padStart(2,"0"),n=B_[t.getMonth()];return{datetime:`${n} ${e} ${t.getFullYear()}`,date_string:`${e} ${n} ${t.getFullYear()}`}}function Fg(t){if(typeof t=="string")return t;if(t&&typeof t=="object"&&"content"in t){let e=t.content;if(typeof e=="string")return e}}function Rg(t){return t===void 0?void 0:JSON.parse(JSON.stringify(t))}function I_(t,e){let n=0;for(;n<t.length&&n<e.length&&t[n]===e[n];)n++;return n}var Xe="<think>",Ft="</think>";function L_(t,e){for(let n=Math.min(e.length-1,t.length);n>0;n--)if(e.startsWith(t.slice(-n)))return n;return 0}var ha=new TextEncoder,Bh=ha.encode(Ft),z_=ha.encode(Xe);function K_(t,e){e:for(let n=0;n+e.length<=t.length;n++){for(let i=0;i<e.length;i++)if(t[n+i]!==e[i])continue e;return n}return-1}var G_=t=>t===32||t===10||t===9||t===13,Pg=new WeakMap;function Ng(t,e,n,i){let s=Pg.get(t);if(!s){let a=[];for(let u=0;u<e;u++){let c=n(u);c?.includes(62)&&a.push([u,c])}Pg.set(t,s={candidates:a,refused:[]})}let r=s.refused[i];if(r)return r;let o=[];for(let[a,u]of s.candidates){let c=new Uint8Array(i+u.length);c.set(Bh.subarray(0,i)),c.set(u,i);let h=K_(c,Bh);h>=0&&!c.subarray(h+Bh.length).every(G_)&&o.push(a)}return s.refused[i]=o}var qg=new WeakMap;function Og(t,e,n,i,s=!1){let r=qg.get(t);if(!r){let h=[];for(let l=0;l<e;l++){let f=n(l);f?.includes(62)&&h.push([l,f])}qg.set(t,r={candidates:h,refused:[],trailing:[]})}let o=s?r.trailing:r.refused,a=o[i];if(a)return a;let u=z_.subarray(i),c=[];for(let[h,l]of r.candidates)l.length>=u.length+(s?1:0)&&u.every((f,p)=>l[p]===f)&&c.push(h);return o[i]=c}var j_=new TextDecoder("utf-8",{fatal:!0}),Dh=t=>{try{return j_.decode(t)}catch{return}};function fa(t){let e=-1,n=-1,i=Qs({format:t.format,onTag:(l,f)=>{e<0?e=f:n<0&&(n=l)}}),s=0;t.startsInThinking&&(i.push(Xe,[0]),s=Xe.length);let r=[],o=0,a=[],u=0,c=()=>{let l=i.state;if(l==="start")return;let f=l==="thinking"&&i.pending>=0&&o===0,p=n>=0?n:f?i.pending:1/0,d=0;for(;d<a.length;d++){let{from:m,to:g}=a[d];if(f&&m>=p)break;e>=0&&m<p&&(g>e||g===m&&m>=e)&&u++}a=d===a.length?[]:a.slice(d)},h=()=>i.state==="thinking"&&i.pending>=0&&o===0?s-i.pending:0;return{get thinking(){return i.state==="thinking"},get answering(){return i.state==="answer"},get closing(){return h()},get opening(){return t.format==="lfm2"&&i.state==="start"&&o===0?s:null},get held(){return h()>0?a.length:0},get tokens(){return u+(i.state==="thinking"?a.length+r.length:0)},observe(l,f=ha.encode(l),p){let d=p??Dh(f),m=p!==void 0?ha.encode(p).length:f.length;if(r.push({place:{from:s,to:s},bytes:m,...d!==void 0&&{text:d}}),o+=m,l||o===0){l&&pa(l,s,r);for(let g of r)a.push(g.place);r=[],o=0}i.push(l,p!==void 0?[l.length-p.length]:[]),s+=l.length,c()}}}function Qs(t={}){return(t.format??"lfm3")!=="lfm2"?U_(t):W_(t)}function U_(t={}){let e="<tool_call>",n="start",i="",s=0,r=[],o=!1,a=!1,u=-1,c=m=>{i=i.slice(m),s+=m,r=r.filter(g=>g>=m).map(g=>g-m)},h=(m,g,w)=>{if(!o){let v=m.trimStart();g+=m.length-v.length,m=v}m&&(o=!0,t.onThought?.(g,g+m.length),w.push({kind:"thinking",text:m}))},l=m=>{let g=0;if(!a)for(;g<i.length&&/\s/.test(i[g])&&!r.includes(g);)g++;let w=i.slice(g),v=r.filter(k=>k>=g).map(k=>k-g),x=s+g;s+=i.length,i="",r=[],w&&(a||t.onAnswer?.(x),a=!0,m.push({kind:"answer",text:w,...v.length&&{tags:v}}))},f=m=>{for(let g of r){let w=i.slice(g),v=m.find(x=>w.startsWith(x));if(v)return{at:g,tag:v};if(m.some(x=>x.startsWith(w)))return{at:g,tag:null}}return null};function p(m,g=[]){r.push(...g.map(v=>v+i.length)),i+=m,u=-1;let w=[];for(;;)if(n==="start"){if(!i)return w;if(r[0]===0&&i.length<Xe.length&&Xe.startsWith(i))return u=s,w;r[0]===0&&i.startsWith(Xe)?(t.onTag?.(s,s+Xe.length),c(Xe.length),n="thinking"):n="answer"}else if(n==="thinking"){let v=f([Ft,e]);if(!v||v.tag===null){let x=v?v.at:i.length;return!v&&i.endsWith(`
`)&&x--,v&&i[x-1]===`
`&&x--,h(i.slice(0,x),s,w),c(x),v&&(u=s+(v.at-x)),w}if(v.tag===Ft){let x=i.slice(0,v.at);h(x.endsWith(`
`)?x.slice(0,-1):x,s,w),t.onTag?.(s+v.at,s+v.at+Ft.length),c(v.at+Ft.length)}else h(i.slice(0,v.at),s,w),t.onTag?.(s+v.at,s+v.at+e.length),c(v.at);n="answer"}else return l(w),w}function d(){let m=[];return n==="thinking"?h(i,s,m):i&&l(m),s+=i.length,i="",r=[],u=-1,m}return{push:p,flush:d,get pending(){return u},get state(){return n}}}function W_(t={}){let e="start",n="",i=0,s=!1,r=!1,o="",a=0,u=-1,c=(p,d,m)=>{if(!s){if(o||(a=d),o+=p,!p.trim())return;p=o,d=a,o=""}p&&(s=!0,t.onThought?.(d,d+p.length),m.push({kind:"thinking",text:p}))},h=p=>{let d=i;return i+=p.length,p?(r||t.onAnswer?.(d),r=!0,[{kind:"answer",text:p}]):[]};function l(p,d){n+=p,u=-1;let m=[];for(;;)if(e==="start")if(n.startsWith(Xe))t.onTag?.(i,i+Xe.length),n=n.slice(Xe.length),i+=Xe.length,e="thinking";else{if(Xe.startsWith(n))return n&&(u=i),m;e="answer"}else if(e==="thinking"){let g=n.indexOf(Ft);if(g<0){let w=L_(n,Ft);return c(n.slice(0,n.length-w),i,m),i+=n.length-w,n=n.slice(n.length-w),w&&(u=i),m}c(n.slice(0,g),i,m),t.onTag?.(i+g,i+g+Ft.length),i+=g+Ft.length,n=n.slice(g+Ft.length),e="answer"}else return m.push(...h(n)),n="",m}function f(){let p=n;if(n="",u=-1,e==="thinking"){let d=[];return c(p,i,d),i+=p.length,d}return h(p)}return{push:l,flush:f,get pending(){return u},get state(){return e}}}function pa(t,e,n){let i=[],s=[],r=0,o=0;for(let c of t){i.push(r),s.push(o);let h=c.codePointAt(0);r+=h<128?1:h<2048?2:h<65536?3:4,o+=c.length}if(s.push(o),n.reduce((c,h)=>c+h.bytes,0)!==r){let c=e+t.length,h=n.length;for(;h>0;){let l=n[h-1].text;if(l===void 0||!t.slice(0,c-e).endsWith(l))break;Object.assign(n[h-1].place,{from:c-l.length,to:c}),c-=l.length,h--}for(let l of n.slice(0,h))Object.assign(l.place,{from:e,to:l.bytes===0?e:c});return}let a=c=>{if(c>=r)return i.length;let h=i.length-1;for(;i[h]>c;)h--;return h},u=0;for(let{place:c,bytes:h}of n){let l=a(u);c.from=e+s[l],c.to=h===0?c.from:e+s[a(u+h-1)+1],u+=h}}function Bg(t,e){let n=0,i=0;for(let s of t)if(!(s.forced||s.to<=s.from)){for(;i<e.length&&e[i][1]<=s.from;)i++;i<e.length&&e[i][0]<s.to&&n++}return n}function Vs(t,e,n){let i="",s=0;for(let r of e){if(r<s)continue;let o=t.startsWith(Ft,r)?Ft:t.startsWith(Xe,r)?Xe:null;o&&(n?.(r,r+o.length),i+=t.slice(s,r),s=r+o.length)}return s===0?t:i+t.slice(s)}var H_=new Set(["description","title","$comment","default","examples"]),Ih=t=>typeof t=="string"&&/^[\x20-\x21\x23-\x5b\x5d-\x7e]*$/.test(t),Dn=t=>t!==null&&typeof t=="object"&&!Array.isArray(t),Dg=(t,e)=>Object.keys(t).every(n=>e.includes(n)||H_.has(n));function zg(t){if(!Dn(t)||t.type!=="object"||t.additionalProperties!==!1||!Dg(t,["type","properties","required","additionalProperties","$schema"]))return!1;let e=t.properties??{};if(!Dn(e))return!1;let n=Object.keys(e);return t.required!==void 0&&(!Array.isArray(t.required)||t.required.some(i=>typeof i!="string"||!n.includes(i)))?!1:Object.entries(e).every(([i,s])=>!Ih(i)||!Dn(s)||!Dg(s,["type","enum","const"])||s.type!==void 0&&s.type!=="string"||"enum"in s&&"const"in s?!1:"const"in s?Ih(s.const):Array.isArray(s.enum)&&s.enum.length>0&&s.enum.every(Ih))}var da=t=>Number.isInteger(t)&&t>=32&&t<=126&&t!==92,Ig=t=>/^[\x21-\x5b\x5d-\x7e\u0120]*$/.test(t),Q_=t=>/^[\x20-\x5b\x5d-\x7e]*$/.test(t),V_=t=>Dn(t)&&t.type==="ByteLevel"&&Object.entries(t).every(([e,n])=>e==="type"||["add_prefix_space","trim_offsets","use_regex"].includes(e)&&typeof n=="boolean"),Lg=new WeakMap;function Kg(t,e,n){let i=Lg.get(t);i||(i=new Map,Lg.set(t,i));let s=`${e}:${n}`;if(i.has(s))return i.get(s);let r=X_(t,e,n);return i.set(s,r),r}function X_(t,e,n){let i=t,s=new Uint32Array(Math.ceil(e/32)),r=new Map,o=new Set([n]),a=h=>Number.isSafeInteger(h)&&h>=0&&h<e,u=h=>{a(h)&&(s[h>>>5]|=1<<(h&31))};for(let h of["special_token_ids","specialTokenIds","all_special_ids","allSpecialIds"]){let l=i[h];if(Array.isArray(l))for(let f of l)a(f)&&o.add(f)}for(let h of["bos_token_id","bosTokenId","pad_token_id","padTokenId","eos_token_id","eosTokenId"]){let l=i[h];a(l)&&o.add(l)}if(Array.isArray(i.tokens))for(let h=0;h<i.tokens.length;h++){let l=i.tokens[h];if(!Array.isArray(l)&&!(l instanceof Uint8Array))return;l.length>0&&Array.from(l).every(da)&&u(h),a(h)&&l.length===1&&da(l[0])&&r.set(h,l[0])}else{let h=i.tokenizerJSON;if(!Dn(h)||!V_(h.decoder)||!Dn(h.model)||!Dn(h.model.vocab))return;for(let[l,f]of Object.entries(h.model.vocab))l.length>0&&Ig(l)&&u(f),a(f)&&l.length===1&&Ig(l)&&r.set(f,l==="\u0120"?32:l.charCodeAt(0));if(Array.isArray(h.added_tokens))for(let l of h.added_tokens)!Dn(l)||!a(l.id)||(s[l.id>>>5]&=~(1<<(l.id&31)),r.delete(l.id),typeof l.content=="string"&&(l.content.length>0&&Q_(l.content)&&u(l.id),l.content.length===1&&da(l.content.charCodeAt(0))&&r.set(l.id,l.content.charCodeAt(0))),l.special&&o.add(l.id))}let c=new Set([...r].filter(([h])=>!o.has(h)).map(([,h])=>h));for(let h=32;h<=126;h++)if(da(h)&&!c.has(h))return;return u(n),s}function gn(t,e,n=0){if(n>64||!Gg(t))return!1;if(e(t))return!0;for(let[i,s]of Object.entries(t))if(Y_.has(i)){if(Gg(s)&&Object.values(s).some(r=>gn(r,e,n+1)))return!0}else if(J_.has(i)){if(Array.isArray(s)?s.some(r=>gn(r,e,n+1)):gn(s,e,n+1))return!0}else if(Z_.has(i)&&Array.isArray(s)&&s.some(r=>gn(r,e,n+1)))return!0;return!1}var Y_=new Set(["properties","patternProperties","$defs","definitions","dependentSchemas","dependencies"]),J_=new Set(["items","additionalItems","additionalProperties","contains","propertyNames","unevaluatedItems","unevaluatedProperties","not","if","then","else"]),Z_=new Set(["prefixItems","anyOf","oneOf","allOf"]),Gg=t=>t!==null&&typeof t=="object"&&!Array.isArray(t);function jg(t){if(Number.isFinite(t))return zh(String(t))}function zh(t){let e=/^(-?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(t);if(!e)return;let[,n,i,s="",r="0"]=e,o=BigInt(i+s),a=s.length-Number(r);return a<0&&(o*=10n**BigInt(-a),a=0),{n:n?-o:o,scale:a}}var ji=(t,e)=>t.n*10n**BigInt(e-t.scale);function ma(t){if(!t)return;if(Lh.has(t))return Lh.get(t);let e=e4(t);return Lh.set(t,e),e}var Lh=new WeakMap;function e4(t){let e=typeof t.type=="string"?[t.type]:Array.isArray(t.type)?t.type.filter(d=>d!=="null"):void 0,n="const"in t?[t.const]:Array.isArray(t.enum)?t.enum:void 0,i=n?.filter(d=>typeof d=="number"&&Number.isFinite(d));if(e&&!(e.length===1&&(e[0]==="integer"||e[0]==="number"))||!e&&!i?.length)return;let s=e?.[0]==="integer",r={integer:s,minExclusive:!1,maxExclusive:!1},o=d=>typeof t[d]=="number"?jg(t[d]):void 0,a=(d,m,g)=>{if(!d)return m?{value:m,exclusive:!0}:void 0;if(!m)return{value:d,exclusive:!1};let w=Math.max(d.scale,m.scale),v=ji(d,w),x=ji(m,w);return(g?x>=v:x<=v)?{value:m,exclusive:!0}:{value:d,exclusive:!1}},u=t.exclusiveMinimum===!0,c=t.exclusiveMaximum===!0,h=a(u?void 0:o("minimum"),o(u?"minimum":"exclusiveMinimum"),!0),l=a(c?void 0:o("maximum"),o(c?"maximum":"exclusiveMaximum"),!1);h&&(r.min=h.value,r.minExclusive=h.exclusive),l&&(r.max=l.value,r.maxExclusive=l.exclusive);let f=t.multipleOf;if(s&&typeof f=="number"&&Number.isSafeInteger(f)&&f>0&&(r.step=BigInt(f)),n)return r.values=(i??[]).filter(d=>(!s||Number.isInteger(d))&&Xg(jg(d),r)).map(d=>JSON.stringify(d)),r;if(!r.min&&!r.max&&!r.step)return;let p=[r.min,r.max].filter(d=>!!d).map(d=>(d.n<0n?-d.n:d.n).toString().length-d.scale);return r.digits=Math.max(0,...p)+(r.step??1n).toString().length+1,r}function Gh(t){return gn(t,e=>ma(e)!==void 0)}var Qg=t=>t>=48&&t<=57||t===45||t===46||t===43||t===101||t===69,Ug={integer:/^-?(?:0|[1-9]\d*)?$/,number:/^-?(?:(?:0|[1-9]\d*)(?:\.\d*)?)?$/},Wg=(t,e)=>t>=0n?(t+e-1n)/e:-(-t/e),Hg=(t,e)=>t>=0n?t/e:-((-t+e-1n)/e);function Vg(t,e){let n=t.scales?.get(e);if(n)return n;let i={min:t.min&&ji(t.min,e),minIn:!t.minExclusive,max:t.max&&ji(t.max,e),maxIn:!t.maxExclusive,unit:t.integer?(t.step??1n)*10n**BigInt(e):void 0};return(t.scales??=new Map).set(e,i),i}function Kh(t,e,n,i,s){if(t.min!==void 0&&(e===void 0||t.min>e||t.min===e&&!t.minIn)&&(e=t.min,n=t.minIn),t.max!==void 0&&(i===void 0||t.max<i||t.max===i&&!t.maxIn)&&(i=t.max,s=t.maxIn),t.unit===void 0)return e===void 0||i===void 0||e<i||e===i&&n&&s;let r=e===void 0?void 0:n?Wg(e,t.unit):Hg(e,t.unit)+1n,o=i===void 0?void 0:s?Hg(i,t.unit):Wg(i,t.unit)-1n;return r===void 0||o===void 0||r<=o}function Xg(t,e){let n=Math.max(t.scale,e.min?.scale??0,e.max?.scale??0),i=ji(t,n);return Kh(Vg(e,n),i,!0,i,!0)}function ga(t,e,n=!1){if(e.values)return n?e.values.includes(t):e.values.some(m=>m.startsWith(t));if(!(e.integer?Ug.integer:Ug.number).test(t))return!1;let i=t.startsWith("-"),s=i?t.slice(1):t,[r,o]=s.split(".");if(n)return r!==""&&o!==""&&Xg(zh(t),e);let a=Math.max(o?.length??0,e.min?.scale??0,e.max?.scale??0),u=Vg(e,a),c=10n**BigInt(a),h=(m,g,w,v)=>i?Kh(u,w===void 0?void 0:-w,v,-m,g):Kh(u,m,g,w,v);if(r==="")return h(0n,!0,void 0,!1);if(o!==void 0){let m=ji(zh(`${r}.${o}`),a);return h(m,!0,m+10n**BigInt(a-o.length),!1)}let l=BigInt(r);if(l===0n)return e.integer?h(0n,!0,0n,!0):h(0n,!0,c,!1);let f=e.digits??0,p=i?u.min===void 0?void 0:-u.min:u.max,d=1n;for(let m=0;m<=f;m++,d*=10n){let g=l*d*c;if(p!==void 0&&g>p)return!1;if(e.integer?h(g,!0,g+(d-1n)*c,!0):h(g,!0,g+d*c,!1))return!0}return!1}var Uh=34,Wh=92,Qh=128,vt=t=>t!==null&&typeof t=="object"&&!Array.isArray(t),Xs=t=>typeof t=="string"&&/^[\x20-\x21\x23-\x5b\x5d-\x7e]*$/.test(t),xa=new Set(["description","title","$comment","default","examples","deprecated","readOnly","writeOnly"]),Jg=["allOf","not","if","then","else","dependentSchemas"],t4=t=>t>=33&&t<=126||t>=161&&t<=172||t>=174&&t<=255?t:t>=256&&t<=288?t-256:t>=289&&t<=322?127+t-289:t===323?173:Qh,Zg=t=>vt(t)&&(t.type==="ByteLevel"||t.type==="Sequence"&&Array.isArray(t.decoders)&&t.decoders.length===1&&Zg(t.decoders[0])),n4=new TextEncoder,Yg=new WeakMap;function Vh(t,e){let n=Yg.get(t);return n||Yg.set(t,n=new Map),n.has(e)||n.set(e,i4(t,e)),n.get(e)}function i4(t,e){let n=new Set;for(let p of["special_token_ids","specialTokenIds","all_special_ids","allSpecialIds"]){let d=t[p];if(Array.isArray(d))for(let m of d)Number.isSafeInteger(m)&&n.add(m)}for(let p of["eos_token_id","eosTokenId","bos_token_id","bosTokenId","pad_token_id","padTokenId"]){let d=t[p];Number.isSafeInteger(d)&&n.add(d)}let i;if(Array.isArray(t.tokens)){let p=t.tokens;i=d=>{let m=p[d];if(!(n.has(d)||!Array.isArray(m)&&!(m instanceof Uint8Array)))return Array.from(m)}}else{let p=t.tokenizerJSON;if(!vt(p)||!Zg(p.decoder)||!vt(p.model)||!vt(p.model.vocab))return null;let d=[],m=new Set;for(let[g,w]of Object.entries(p.model.vocab))typeof w=="number"&&(d[w]=g);if(Array.isArray(p.added_tokens))for(let g of p.added_tokens){if(!vt(g)||!Number.isSafeInteger(g.id))continue;let w=g.id;d[w]=typeof g.content=="string"?g.content:void 0,m.add(w),g.special&&n.add(w)}i=g=>{let w=d[g];if(!(w===void 0||n.has(g)))return m.has(g)?Array.from(n4.encode(w)):Array.from(w,v=>t4(v.charCodeAt(0)))}}let s=Math.ceil(e/32),r=new Uint32Array(s),o=new Uint32Array(s),a=new Uint32Array(s),u=new Uint32Array(s),c=new Uint32Array(s),h=new Uint16Array(e),l=0,f=new Set;for(let p=0;p<e;p++){let d=i(p);if(!d||d.length===0)continue;h[p]=Math.min(d.length,65535),l=Math.max(l,d.length),d.length===1&&f.add(d[0]);let m=!1,g=!1,w=!1,v=!1;for(let x=0;x<d.length;x++)d[x]===Wh||d[x]>=Qh?m=!0:d[x]===Uh?g=!0:n0(d[x])?w=!0:(d[x]>=48&&d[x]<=57||d[x]===45)&&(v=!0);v&&(c[p>>>5]|=1<<(p&31)),w&&(u[p>>>5]|=1<<(p&31)),g&&(a[p>>>5]|=1<<(p&31)),m&&(r[p>>>5]|=1<<(p&31),g&&(o[p>>>5]|=1<<(p&31)))}for(let p=32;p<=126;p++)if(p!==Wh&&!f.has(p))return null;return{codes:i,escapes:r,quoted:o,quotes:a,spaces:u,numerals:c,lengths:h,longest:l}}function s4(t,e){if(e==="#")return t;if(!e.startsWith("#/"))return;let n=t;for(let i of e.slice(2).split("/")){let s=decodeURIComponent(i).replace(/~1/g,"/").replace(/~0/g,"~");if(vt(n)&&Object.hasOwn(n,s))n=n[s];else if(Array.isArray(n)&&/^\d+$/.test(s))n=n[Number(s)];else return}return n}function Ui(t,e,n=0){if(!vt(e)||n>32)return null;let i=s=>Object.keys(e).every(r=>r===s||xa.has(r));if("$ref"in e)return typeof e.$ref=="string"&&i("$ref")?Ui(t,s4(t,e.$ref),n+1):null;for(let s of["anyOf","oneOf"]){if(!(s in e))continue;let r=e[s];if(!Array.isArray(r)||!i(s))return null;let o=r.filter(a=>!(vt(a)&&a.type==="null"));return o.length===1?Ui(t,o[0],n+1):null}return Jg.some(s=>s in e)?null:e}function e0(t){if(!vt(t)||"$ref"in t||Jg.some(e=>e in t))return null;for(let e of["anyOf","oneOf"]){if(!(e in t))continue;let n=t[e];if(!Array.isArray(n)||!Object.keys(t).every(s=>s===e||xa.has(s)))return null;let i=n.map((s,r)=>({branch:s,i:r})).filter(({branch:s})=>!(vt(s)&&s.type==="null"));return i.length===1?{branch:i[0].i,key:e}:null}return"self"}var t0=t=>!!t&&t.additionalProperties===!1&&!("patternProperties"in t)&&(t.properties===void 0||vt(t.properties)&&Object.keys(t.properties).every(Xs)),r4=new Set(["type","properties","required","additionalProperties",...xa]),o4=new Set(["type","items","minItems","maxItems",...xa]),n0=t=>t===32||t===10||t===13||t===9;function i0(t){if(!t0(t)||!vt(t.properties)||!Object.keys(t).every(s=>r4.has(s)))return;let e=Object.keys(t.properties);if(e.length<2)return;let n=Array.isArray(t.required)?t.required:[],i=e.filter(s=>n.includes(s));return{order:[...i,...e.filter(s=>!n.includes(s))],required:i.length}}function jh(t){if(!t.order)return;let e=t.next??0;return e<(t.required??0)?[t.order[e]]:t.order.slice(e)}var a4=t=>t?"const"in t?Xs(t.const):Array.isArray(t.enum)&&t.enum.every(e=>typeof e!="string"||Xs(e)):!1,Hh=class t{root;ordered;frames=[];inString=!1;escaped=!1;isKey=!1;fixed=!1;min;max;chars=0;hex=0;hexValue=0;high=!1;ended=!1;spaced=!1;run=null;number=null;constructor(e,n=!1){this.root=e,this.ordered=n}clone(){let e=new t(this.root,this.ordered);return e.frames=this.frames.map(n=>({...n})),e.inString=this.inString,e.escaped=this.escaped,e.isKey=this.isKey,e.fixed=this.fixed,e.min=this.min,e.max=this.max,e.chars=this.chars,e.hex=this.hex,e.hexValue=this.hexValue,e.high=this.high,e.ended=this.ended,e.spaced=this.spaced,e.run=this.run&&{...this.run},e.number=this.number&&{...this.number},e}closable(){let e=this.frames[this.frames.length-1];if(!e)return;if(e.object)return e.order?(e.next??0)>=(e.required??0):void 0;let n=e.schema;if(!(!n||!Object.keys(n).every(i=>o4.has(i))))return e.index+1>=(typeof n.minItems=="number"?n.minItems:0)}long(){return this.max!==void 0&&this.chars>this.max}valueSchema(){let e=this.frames[this.frames.length-1];if(!e)return Ui(this.root,this.root);if(!e.schema)return null;if(e.object){let i=e.schema.properties;return e.key!==null&&vt(i)&&Object.hasOwn(i,e.key)?Ui(this.root,i[e.key]):null}let n=e.schema.prefixItems;return Array.isArray(n)&&e.index<n.length?Ui(this.root,n[e.index]):"items"in e.schema?Ui(this.root,e.schema.items):null}feed(e){if(this.inString)return this.feedString(e);let n=!1;if(this.number)Qg(e)?(this.number.text+=String.fromCharCode(e),n=!ga(this.number.text,this.number.bounds)):(n=!ga(this.number.text,this.number.bounds,!0),this.number=null);else if(this.ordered&&(e===45||e>=48&&e<=57)){let i=ma(this.valueSchema());i&&(this.number={bounds:i,text:String.fromCharCode(e)},n=!ga(this.number.text,i))}return this.feedStructure(e)||n}feedString(e){let n=this.frames[this.frames.length-1];{if(this.escaped)return this.escaped=!1,e===117?(this.hex=4,this.hexValue=0,this.fixed):(this.high=!1,this.chars++,this.fixed||this.long());if(this.hex>0){this.hex--;let s=e>=48&&e<=57?e-48:(e|32)>=97&&(e|32)<=102?(e|32)-87:0;this.hexValue=this.hexValue*16+s;let r=this.high&&this.max!==void 0&&this.chars>=this.max;if(r&&this.hex===3&&s!==13||r&&this.hex===2&&s<12)return!0;if(this.hex>0)return!1;let o=this.hexValue;return this.high&&o>=56320&&o<=57343?(this.high=!1,!1):(this.high=o>=55296&&o<=56319,this.chars++,this.long())}if(e===Uh){if(this.inString=!1,this.ended=!this.isKey,this.isKey&&n){let s=jh(n);return s?n.key===null||!s.includes(n.key)?!0:(n.next=n.order.indexOf(n.key)+1,!1):!1}return this.min!==void 0&&this.chars<this.min}if(e===Wh)return this.escaped=!0,this.isKey&&n&&(n.key=null),this.fixed||this.max!==void 0&&this.chars>=this.max&&!this.high;(e<128||e>=192)&&(this.chars++,this.high=!1);let i=this.long();if(e>=Qh)return this.isKey&&n&&(n.key=null),this.fixed||i;if(this.isKey&&n&&n.key!==null){n.key+=String.fromCharCode(e);let s=jh(n);if(s&&!s.some(r=>r.startsWith(n.key)))return!0}return i}}feedStructure(e){let n=this.frames[this.frames.length-1];if(this.ordered&&n0(e)){let i=this.run??={space:!1,newlines:0,indent:0};if(e===10){if(i.space||i.indent>0||i.newlines>=2)return!0;i.newlines++}else if(i.newlines>0&&(e===32||e===9)){if(i.indent>=20)return!0;i.indent++}else if(e===32&&!i.space)i.space=!0;else return!0;if(this.ended){this.ended=!1;let s=this.closable();if(s===!1)return!0;this.spaced=s===!0}return!1}if(this.ordered){if(this.run=null,e===44&&this.spaced)return!0;this.spaced=!1,this.ended=e>=48&&e<=57||(e|32)>=97&&(e|32)<=122||e===46||e===43||e===45}switch(e){case Uh:if(this.inString=!0,this.isKey=!!n&&n.object&&n.expectKey,this.chars=0,this.hex=0,this.high=!1,this.min=void 0,this.max=void 0,this.isKey)n.key="",this.fixed=t0(n.schema);else{let i=this.valueSchema();this.fixed=a4(i),i&&(this.min=typeof i.minLength=="number"?i.minLength:void 0,this.max=typeof i.maxLength=="number"?i.maxLength:void 0)}break;case 123:{let i=this.valueSchema(),s=this.ordered?i0(i):void 0;this.frames.push({object:!0,schema:i,key:null,expectKey:!0,index:0,...s&&{order:s.order,required:s.required,next:0}});break}case 91:this.frames.push({object:!1,schema:this.valueSchema(),key:null,expectKey:!1,index:0});break;case 125:case 93:this.frames.pop(),this.ended=this.ordered;break;case 44:if(n?.object){n.expectKey=!0;let i=jh(n);if(i&&i.length===0)return!0}else n&&n.index++;break;case 58:n&&(n.expectKey=!1);break}return!1}};function u4(t){return gn(t,e=>i0(e)!==void 0)}function Xh(t){return gn(t,e=>typeof e.minLength=="number"||typeof e.maxLength=="number")}var wa=class t{tokens;bounded;numbers;position;constructor(e,n,i=!1,s,r=n!==void 0&&(Xh(n)||i&&(Gh(n)||u4(n))),o=n!==void 0&&i&&Gh(n)){this.tokens=e,this.bounded=r,this.numbers=o,this.position=s??new Hh(n,i)}filter(e){let n=this.position,{escapes:i,quoted:s,quotes:r,spaces:o,numerals:a,lengths:u}=this.tokens,c=n.inString&&n.fixed?i:this.bounded?r:s,h=n.inString&&n.min!==void 0&&n.chars<n.min,l=n.inString&&n.max!==void 0?n.max-n.chars:1/0,f=n.frames[n.frames.length-1],p=n.ordered&&(n.inString?!n.isKey:n.ended||n.spaced),d=!!f?.order&&(n.inString?n.isKey:!0)||!n.inString&&p,m=p&&n.inString,g=n.ordered,w=this.numbers&&!n.inString&&(n.number!==null||ma(n.valueSchema())!==void 0),v=this.numbers&&!w,x=l<this.tokens.longest||d||w,k;for(let y=0;y<e.length;y++){let b=e[y]&((c?c[y]:0)|(h?r[y]:0)|(m?r[y]:0)|(g?n.inString?r[y]&o[y]:o[y]:0)|(v?n.inString?r[y]&a[y]:a[y]:0)|(x?-1:0));for(;b!==0;){let S=b&-b;b^=S;let $=(y<<5)+31-Math.clz32(S);x&&!d&&!w&&u[$]<=l&&!((c?c[y]:0)&S)&&!((h||m?r[y]:0)&S)&&!((g?o[y]:0)&S)&&!((v?a[y]:0)&S)||this.spoils($)&&(k??=e.slice(),k[y]&=~S)}}return k??e}spoils(e){let n=this.tokens.codes(e);if(!n)return!1;let i=this.position.clone();for(let s=0;s<n.length;s++)if(i.feed(n[s]))return!0;return!1}accept(e){let n=this.tokens.codes(e);if(n)for(let i=0;i<n.length;i++)this.position.feed(n[i])}clone(){return new t(this.tokens,void 0,!1,this.position.clone(),this.bounded,this.numbers)}};var s0=new Set([32,10,13,9]),c4=/^[ĠĊčĉ]+$/,r0=34,o0=92,l4=36,a0=(t,e,n)=>(t.strings.get(e)??l4)>>n*2&3;function h4(t){let e=0;for(let n=0;n<3;n++){let i=n;for(let s of t)i===2?i=1:s===r0?i=i===0?1:0:s===o0&&i===1&&(i=2);e|=i<<n*2}return e}var Yh=new WeakMap,Ys=t=>t!==null&&typeof t=="object"&&!Array.isArray(t),u0=t=>Ys(t)&&(t.type==="ByteLevel"||t.type==="Sequence"&&Array.isArray(t.decoders)&&t.decoders.length===1&&u0(t.decoders[0]));function c0(t){if(Yh.has(t))return Yh.get(t);let e=f4(t);return Yh.set(t,e),e}function f4(t){let e=new Set;for(let u of["special_token_ids","specialTokenIds","all_special_ids","allSpecialIds"]){let c=t[u];if(Array.isArray(c))for(let h of c)Number.isSafeInteger(h)&&e.add(h)}let n=[],i=new Map,s=(u,c,h)=>{c.length===0||e.has(u)||(h?n.push(u):(c.includes(r0)||c.includes(o0))&&i.set(u,h4(c)))};if(Array.isArray(t.tokens))return t.tokens.forEach((u,c)=>{if(!Array.isArray(u)&&!(u instanceof Uint8Array))return;let h=Array.from(u);s(c,h,h.every(l=>s0.has(l)))}),{whitespace:n,strings:i};let r=t.tokenizerJSON;if(!Ys(r)||!u0(r.decoder)||!Ys(r.model)||!Ys(r.model.vocab))return null;let o=new Map;if(Array.isArray(r.added_tokens))for(let u of r.added_tokens)Ys(u)&&Number.isSafeInteger(u.id)&&o.set(u.id,u);let a=u=>Array.from(u,c=>c.charCodeAt(0));for(let[u,c]of Object.entries(r.model.vocab))typeof c=="number"&&!o.has(c)&&s(c,a(u),c4.test(u));for(let[u,c]of o){if(c.special||typeof c.content!="string")continue;let h=a(c.content);s(u,h,h.every(l=>s0.has(l)))}return{whitespace:n,strings:i}}var p4=8,Ze=class extends Error{code;constructor(e,n,i){super(n,i),this.code=e,this.name="StructuredOutputError"}};function et(t,e){return Number.isSafeInteger(e)&&e>=0&&e>>>5<t.length&&(t[e>>>5]&1<<(e&31))!==0}var d4,m4=()=>d4??=import("./json-schema.browser-KKOVAGQF.js").then(t=>t.loadJsonGuidance()),l0=new WeakMap;function g4(t,e){if(e===void 0)return t;let n=l0.get(t);n||(n=new Map,l0.set(t,n));let i=n.get(e);return i||(i=new Proxy(t,{get(s,r,o){return r==="eos_token_id"||r==="eosTokenId"?e:Reflect.get(s,r,o)}}),n.set(e,i)),i}var Zh=class t{interpreter;vocabSize;eosTokenId;endAtAcceptance;canonicalMask;shadow;whitespace;tokens;fixed;mask;accepting=!1;disposed=!1;constructor(e,n,i,s,r,o,a,u,c){this.interpreter=e,this.vocabSize=n,this.eosTokenId=i,this.endAtAcceptance=s,this.canonicalMask=r,this.shadow=o,this.whitespace=a,this.tokens=u,this.fixed=c}whitespaceRun=0;stringState=0;fullSchemaAccepts(){return!this.shadow||this.shadowEnded||this.shadow.validateCandidates(Uint32Array.of(this.eosTokenId))[0]===1}shadowEnded=!1;mismatch(){throw new Ze("schema-mismatch","The output can't satisfy the JSON Schema's pattern, format or numeric constraints.")}check(){if(this.disposed)throw new Ze("constraint-violation","The structured-output constraint has been disposed.")}computeMask(){if(this.check(),this.mask)return this.mask;let e=this.interpreter.computeMask();if("stop"in e){if(e.reason!=="accepted")throw new Ze("constraint-dead-end","No token can complete the requested output schema.");this.fullSchemaAccepts()||this.mismatch(),this.accepting=!0;let o=new Uint32Array(Math.ceil(this.vocabSize/32));return o[this.eosTokenId>>>5]|=1<<(this.eosTokenId&31),this.mask=o}let n=this.canonicalMask,i=this.whitespace&&this.whitespaceRun>=p4?this.whitespace:void 0,s=n||i?e.mask.map((o,a)=>o&(n?n[a]:-1)&(i?~i[a]:-1)):e.mask,r=this.fixed?this.fixed.filter(s):s;if(this.shadow&&et(r,this.eosTokenId)&&!this.fullSchemaAccepts()&&(r[this.eosTokenId>>>5]&=~(1<<(this.eosTokenId&31)),r.some(o=>o!==0)||this.mismatch()),!r.some(o=>o!==0))throw new Ze("constraint-dead-end","No token can complete the requested output schema.");if(this.accepting=et(r,this.eosTokenId),this.accepting&&this.endAtAcceptance){let o=new Uint32Array(r.length);return o[this.eosTokenId>>>5]|=1<<(this.eosTokenId&31),this.mask=o}return this.mask=r}get complete(){return this.computeMask(),this.accepting}accept(e){if(this.check(),!et(this.computeMask(),e))throw new Ze("constraint-violation",`Token ${e} violates the requested output schema.`);let n=this.interpreter.commitToken(e);if(n.backtrack||n.ffTokens.length)throw new Ze("constraint-violation","Unexpected constraint backtracking or token insertion.");if(this.mask=void 0,this.fixed?.accept(e),this.whitespace&&this.tokens&&(this.whitespaceRun=this.stringState===0&&et(this.whitespace,e)?this.whitespaceRun+1:0,this.stringState=a0(this.tokens,e,this.stringState)),this.shadow){try{this.shadow.commitToken(e)}catch{this.mismatch()}e===this.eosTokenId&&(this.shadowEnded=!0)}}clone(){this.check();let e=new t(this.interpreter.clone(),this.vocabSize,this.eosTokenId,this.endAtAcceptance,this.canonicalMask,this.shadow?.clone(),this.whitespace,this.tokens,this.fixed?.clone());return e.shadowEnded=this.shadowEnded,e.whitespaceRun=this.whitespaceRun,e.stringState=this.stringState,e}dispose(){this.disposed||(this.disposed=!0,this.interpreter.dispose(),this.shadow?.dispose(),this.mask=void 0)}};function ef(t){if(!t||typeof t!="object"||Array.isArray(t))return!1;let e=t;if("const"in e)return typeof e.const!="number";if(Array.isArray(e.enum))return e.enum.every(n=>typeof n!="number");if(typeof e.type=="string")return e.type!=="number"&&e.type!=="integer";if(Array.isArray(e.type))return!e.type.includes("number")&&!e.type.includes("integer");for(let n of["anyOf","oneOf"]){let i=e[n];if(Array.isArray(i)&&i.every(ef))return!0}return Array.isArray(e.allOf)&&e.allOf.some(ef)}var h0={whitespace_flexible:!1,key_separator:":",item_separator:","},f0={whitespace_flexible:!0,key_separator:":",item_separator:","},w4={whitespace_flexible:!1,key_separator:": ",item_separator:","};function p0(t,e){if(t&&typeof t=="object"&&!Array.isArray(t)){let n=t,i=n["x-guidance"];return{...n,"x-guidance":{...i&&typeof i=="object"&&!Array.isArray(i)?i:{},...e}}}return{allOf:[t],"x-guidance":e}}var x4=new Set(["pattern","format","minimum","maximum","exclusiveMinimum","exclusiveMaximum","multipleOf"]),d0=["properties","patternProperties","$defs","definitions","dependentSchemas"],m0=["items","additionalItems","additionalProperties","contains","propertyNames","unevaluatedItems","unevaluatedProperties"],g0=["prefixItems","anyOf","oneOf","allOf"],v4=["not","if","then","else"],wn=t=>!!t&&typeof t=="object"&&!Array.isArray(t),y4=t=>t===null?"null":Array.isArray(t)?"array":typeof t=="number"?Number.isInteger(t)?"integer":"number":typeof t,b4=new Set(["minLength","maxLength"]);function k4(t,e={}){let n=!1,i=(r,o=!1)=>{if(Array.isArray(r))return r.map(l=>i(l));if(!wn(r))return r;let a=o&&e.lengths?e0(r):null,u=a==="self",c={};for(let[l,f]of Object.entries(r)){if(x4.has(l)||u&&b4.has(l)){n=!0;continue}if(d0.includes(l)&&wn(f))c[l]=Object.fromEntries(Object.entries(f).map(([p,d])=>[p,i(d,u&&l==="properties"&&Xs(p))]));else if(g0.includes(l)&&Array.isArray(f))c[l]=f.map((p,d)=>i(p,u&&l==="prefixItems"||a!==null&&typeof a=="object"&&a.key===l&&a.branch===d));else if(m0.includes(l))c[l]=i(f,u&&l==="items");else if(l==="not"||l==="if"||l==="then"||l==="else"){let p=n;n=!1;let d=i(f),m=n;n=p||m,m?l==="then"||l==="else"?c[l]=d:c[l]={__drop:!0}:c[l]=d}else c[l]=f}wn(c.not)&&c.not.__drop&&delete c.not,wn(c.if)&&c.if.__drop&&(delete c.if,delete c.then,delete c.else);let h="enum"in c?c.enum:"const"in c?[c.const]:void 0;if(Array.isArray(h)&&h.some(l=>typeof l=="number")&&(n=!0,delete c.enum,delete c.const,c.type===void 0)){let l=[...new Set(h.map(y4))];c.type=l.length===1?l[0]:l}return c};return{schema:i(t,!0),loosened:n}}var _4=new Set(["description","title","$comment","default","examples","deprecated","readOnly","writeOnly"]),$4=1<<20;function S4(t){if(!wn(t))return t;let e=t,n=a=>{let u=/^#\/(\$defs|definitions)\/([^/]+)$/.exec(a),c=u?e[u[1]]:void 0,h=u?decodeURIComponent(u[2]).replace(/~1/g,"/").replace(/~0/g,"~"):"";return u&&wn(c)&&Object.hasOwn(c,h)?c[h]:void 0},i=0,s=!1,r=(a,u)=>{if(Array.isArray(a))return a.map(l=>r(l,u));if(!wn(a))return a;let c=a.$ref;if(typeof c=="string"){let l=n(c),f=Object.keys(a).every(p=>p==="$ref"||_4.has(p));if(wn(l)&&f&&!u.has(c)&&i<$4){i+=JSON.stringify(l).length;let{$ref:p,...d}=a;return{...r(l,new Set([...u,c])),...d}}return s=!0,a}let h={};for(let[l,f]of Object.entries(a))a===e&&(l==="$defs"||l==="definitions")||(h[l]=d0.includes(l)&&wn(f)?Object.fromEntries(Object.entries(f).map(([p,d])=>[p,r(d,u)])):g0.includes(l)||m0.includes(l)||v4.includes(l)?r(f,u):f);return h},o=r(e,new Set);return s&&("$defs"in e&&(o.$defs=e.$defs),"definitions"in e&&(o.definitions=e.definitions)),o}function A4(t){let e=t;if(Array.isArray(e.tokens))return e.tokens.length;let n=-1;for(let i of Object.values(e.tokenizerJSON?.model?.vocab??{}))typeof i=="number"&&i>n&&(n=i);for(let i of e.tokenizerJSON?.added_tokens??[])typeof i.id=="number"&&i.id>n&&(n=i.id);return n+1}async function va(t){let e=await m4(),n=g4(t.tokenizer,t.eosTokenId),i={maxTokens:t.maxTokens??Number.MAX_SAFE_INTEGER,maxOutputBytes:Number.MAX_SAFE_INTEGER},s=S4(t.schema),r=Xh(s)&&!!Vh(n,A4(n)),o=k4(s,{lengths:r}),a=t.layout==="compact"?null:c0(n),u=t.layout==="compact"?h0:a?.whitespace.length?f0:w4,c,h;try{let m=e.createInterpreter({tokenizer:n,response_format:{type:"json_schema",json_schema:p0(s,u)},limits:i});o.loosened?(h=m,c=e.createInterpreter({tokenizer:n,response_format:{type:"json_schema",json_schema:p0(o.schema,u)},limits:i})):c=m}catch(m){h?.dispose();let g=m instanceof Error?m.message:String(m),w=/tokenizer|vocabulary|token id|EOS/i.test(g);throw new Ze(w?"invalid-tokenizer":"unsupported-schema",`Cannot enforce structured output: ${g}`,{cause:m})}let l,f;try{let m=c.computeMask();if("stop"in m)throw new Ze("constraint-dead-end","No token can complete the requested output schema.");l=m.vocabSize;let g=n;if(f=t.eosTokenId??g.eos_token_id??g.eosTokenId??g.eos_token??g.tokenizer?.eos_token_id??-1,!Number.isSafeInteger(f)||f<0||f>=l)throw new Error("An exact EOS token id is required for structured output.")}catch(m){throw c.dispose(),h?.dispose(),m instanceof Ze?m:new Ze("invalid-tokenizer",m instanceof Error?m.message:String(m),{cause:m})}let p=Vh(n,l),d;if(u===f0&&a&&!p){d=new Uint32Array(Math.ceil(l/32));for(let m of a.whitespace)m>=0&&m<l&&(d[m>>>5]|=1<<(m&31))}return new Zh(c,l,f,ef(s),zg(s)?Kg(n,l,f):void 0,h,d,a??void 0,p?new wa(p,s,u!==h0):void 0)}var Jh=256,E4={tokens:Array.from({length:257},(t,e)=>e===Jh?[]:[e]),eos_token_id:Jh,special_token_ids:[Jh]};function tf(t,e=new Set){if(t===null||typeof t=="string"||typeof t=="boolean")return!0;if(typeof t=="number")return Number.isFinite(t);if(typeof t!="object"||e.has(t))return!1;let n=Object.getPrototypeOf(t);if(!Array.isArray(t)&&n!==Object.prototype&&n!==null)return!1;e.add(t);let i=Array.isArray(t)?Array.from({length:t.length},(s,r)=>r in t&&tf(t[r],e)).every(Boolean):Object.values(t).every(s=>tf(s,e));return e.delete(t),i}async function w0(t,e){let n;try{n=await va({schema:t,tokenizer:E4,layout:"compact"})}catch(i){if(i instanceof Ze&&i.code==="constraint-dead-end")return!1;throw i}try{if(!tf(e))return!1;let i=JSON.stringify(e);for(let s of new TextEncoder().encode(i)){if(!et(n.computeMask(),s))return!1;n.accept(s)}return n.complete}catch(i){if(i instanceof Ze&&(i.code==="constraint-violation"||i.code==="constraint-dead-end"||i.code==="schema-mismatch"))return!1;throw i}finally{n.dispose()}}var pt=class extends Error{code;constructor(e,n,i){super(e,i),this.code=n}},T4=[[/context was lost/i,"gpu-context-lost"],[/out of memory/i,"out-of-memory"],[/no WebGL 2|no OffscreenCanvas|EXT_color_buffer_float|textures go up to/i,"webgl2-unavailable"]];function x0(t){return t instanceof pt&&(t.code==="download-failed"||t.code==="storage-full")}function Wi(t){if(t instanceof pt)return t.code;if(t instanceof Ze)return t.code==="unsupported-schema"?"invalid-schema":t.code==="schema-mismatch"?"invalid-output":void 0;if(Vo(t))return"storage-full";if(t instanceof ae)return T4.find(([e])=>e.test(t.message))?.[1]}function nf(t,e){if(e?.aborted||t instanceof pt)return t;let n=t?.message??String(t);return Vo(t)?new pt(`There's no room left to store the model: ${n}`,"storage-full",{cause:t}):new pt(`Couldn't download the model: ${n}`,"download-failed",{cause:t})}var ct=t=>!!t&&typeof t=="object"&&!Array.isArray(t),M4=["properties","patternProperties","$defs","definitions","dependentSchemas"],F4=["items","additionalItems","additionalProperties","unevaluatedItems","unevaluatedProperties","propertyNames","contains","not","if","then","else"],R4=["prefixItems","allOf","anyOf","oneOf"];function _a(t,e){for(let[n,i]of Object.entries(t))if(M4.includes(n)&&ct(i))for(let[s,r]of Object.entries(i))e(r,[n,s],n);else if(F4.includes(n))Array.isArray(i)?i.forEach((s,r)=>e(s,[n,String(r)],n)):e(i,[n],n);else if(R4.includes(n)&&Array.isArray(i))i.forEach((s,r)=>e(s,[n,String(r)],n));else if(n==="dependencies"&&ct(i))for(let[s,r]of Object.entries(i))Array.isArray(r)||e(r,[n,s],"dependentSchemas")}function sf(t,e){let n={...t};return _a(t,(i,s)=>{let r=e(i,s);if(s.length===1)n[s[0]]=r;else{let o=n[s[0]];Array.isArray(o)?(o===t[s[0]]&&(n[s[0]]=[...o]),n[s[0]][Number(s[1])]=r):(o===t[s[0]]&&(n[s[0]]={...o}),n[s[0]][s[1]]=r)}}),n}var Js=t=>"#"+t.map(e=>"/"+e.replace(/~/g,"~0").replace(/\//g,"~1")).join(""),ya=["patternProperties","additionalProperties","unevaluatedProperties","allOf","anyOf","oneOf","$ref","if","then","else","dependentSchemas","dependencies","const","enum"],C4=new Set(["not","if","oneOf","contains"]),ba=0,ka=1,v0=2;function $a(t){if(!ct(t))return t;let e=!0,n=f=>{ct(f)&&("$id"in f&&f!==t&&(e=!1),("$anchor"in f||"$dynamicRef"in f||"$dynamicAnchor"in f||"$recursiveRef"in f)&&(e=!1),"$ref"in f&&!(typeof f.$ref=="string"&&f.$ref.startsWith("#"))&&(e=!1),_a(f,n))};if(n(t),!e)return t;let i=new Map,s=(f,p)=>{ct(f)&&(i.set(Js(p),f),_a(f,(d,m)=>s(d,[...p,...m])))};s(t,[]);let r=new Map,o=(f,p,d)=>{if(!ct(f)||(r.get(p)??-1)>=d)return!0;r.set(p,d);let m=ya.filter(v=>v in f),g=(...v)=>!("properties"in f)&&m.every(x=>v.includes(x)),w=!0;if("$ref"in f){let v=decodeURIComponent(f.$ref),x=i.get(v==="#"?"#":v);if(!x)return!1;w=o(x,v,g("$ref")?d:Math.max(d,ka))}return _a(f,(v,x,k)=>{let y;d===v0||C4.has(k)?y=v0:k==="$defs"||k==="definitions"?y=ba:k==="anyOf"?y=g("anyOf")?d:ka:k==="then"||k==="else"?y=g("if","then","else")?d:ka:k==="allOf"||k==="dependentSchemas"?y=ka:y=ba,o(v,p==="#"?Js(x):p+Js(x).slice(1),y)||(w=!1)}),w};if(!o(t,"#",ba))return t;let a=(f,p)=>{if(!ct(f))return null;if("$ref"in f){let m=decodeURIComponent(f.$ref);return Object.keys(f).length!==1||p.has(m)?null:(p.add(m),a(i.get(m),p))}if(ya.some(m=>m in f)||f.type!==void 0&&f.type!=="object")return null;let d=Array.isArray(f.required)?f.required:[];return{keys:ct(f.properties)?Object.keys(f.properties):[],required:d}},u=f=>{if(f.type!==void 0&&f.type!=="object"||!Array.isArray(f.allOf)||ya.some(m=>m!=="allOf"&&m in f))return null;let p=new Set(ct(f.properties)?Object.keys(f.properties):[]),d=new Set(Array.isArray(f.required)?f.required:[]);for(let m of f.allOf){let g=a(m,new Set);if(!g)return null;g.keys.forEach(w=>p.add(w)),g.required.forEach(w=>d.add(w))}return[...d].every(m=>p.has(m))?[...p]:null},c=new Set(["type","properties","required","title","description","$comment"]),h=(f,p,d)=>{let m=f.allOf.map((x,k)=>{if(ct(x)&&"$ref"in x){let y=decodeURIComponent(x.$ref);return l(i.get(y),y)}return l(x,(d==="#"?"#":d)+`/allOf/${k}`)});if(!m.every(x=>ct(x)&&Object.keys(x).every(k=>c.has(k))))return null;let g=new Map,w=new Set(Array.isArray(p.required)?p.required:[]);for(let x of[p,...m]){if(ct(x.properties))for(let[k,y]of Object.entries(x.properties))g.set(k,[...g.get(k)??[],y]);x!==p&&Array.isArray(x.required)&&x.required.forEach(k=>w.add(k))}let v={...p};return delete v.allOf,{...v,type:"object",properties:Object.fromEntries([...g].map(([x,k])=>[x,k.length===1?k[0]:{allOf:k}])),...w.size>0&&{required:[...w]},additionalProperties:!1}},l=(f,p)=>{if(!ct(f))return f;let d=sf(f,(g,w)=>l(g,p==="#"?Js(w):p+Js(w).slice(1)));if(r.get(p)!==ba)return d;if((d.type==="object"||Array.isArray(d.type)&&d.type.includes("object")||d.type===void 0)&&"properties"in d&&!ya.some(g=>g in d))d.additionalProperties=!1;else{let g=u(f),w=g&&h(f,d,p);if(w)return w;if(g){let v=ct(d.properties)?d.properties:{};d.properties={...Object.fromEntries(g.map(x=>[x,{}])),...v},d.additionalProperties=!1}}return d};return l(t,"#")}function y0(t){let e=t.function.parameters;if(e!=null){if(!ct(e))throw new pt(`Tool ${t.function.name}'s parameters aren't a JSON Schema object.`,"invalid-schema");if(e.type!==void 0&&e.type!=="object")throw new pt(`Tool ${t.function.name}'s parameters must describe an object.`,"invalid-schema")}}function b0(t,e="auto"){if(e==="auto")return{mode:"auto",tools:t};if(e==="none")return{mode:"none",tools:t};if(e==="required"||e==="any"){if(!t.length)throw new Error(`toolChoice "${e}" needs at least one tool.`);return t.forEach(y0),{mode:"required",tools:t}}let n="name"in e?[e.name]:e.names,i="name"in e?"required":e.mode,s=n.map(r=>{let o=t.filter(a=>a.function.name===r);if(!r||o.length!==1)throw new Error(`toolChoice names ${r}, which isn't one of the tools.`);return o[0]});if(!s.length){if(i==="required")throw new Error("A required allowed_tools choice must list at least one tool.");return{mode:"none",tools:t}}return s.forEach(y0),{mode:i,tools:t,callable:s}}var lt=t=>!!t&&typeof t=="object"&&!Array.isArray(t);function Zs(t,e){if(e==="#")return t;if(!e.startsWith("#/"))return;let n=t;for(let i of e.slice(2).split("/")){let s=decodeURIComponent(i).replace(/~1/g,"/").replace(/~0/g,"~");if(!lt(n)&&!Array.isArray(n)||!Object.hasOwn(n,s))return;n=n[s]}return n}function P4(t,e){let n=e;for(let i=0;i<16&&lt(n)&&typeof n.$ref=="string"&&!("properties"in n);i++){let s=Zs(t,n.$ref);if(s===void 0)return n;n=s}return n}function hi(t){let e=lt(t.function.parameters)?t.function.parameters:{},n=P4(e,e),i=lt(n)&&lt(n.properties)?Object.entries(n.properties):[],s=new Set(i.map(([o])=>o)),r=new Set;for(let o=e,a=0;lt(o)&&a<17;a++){if(Array.isArray(o.required))for(let u of o.required)typeof u=="string"&&r.add(u);if(o===n||typeof o.$ref!="string")break;o=Zs(e,o.$ref)}return{name:t.function.name,root:e,properties:i,required:i.map(([o])=>o).filter(o=>r.has(o)&&s.has(o))}}var q4=/^#\/(\$defs|definitions)\/[^/]+$/,N4=new Set(["title","description","$comment","examples","default","deprecated","readOnly","writeOnly"]);function _0(t,e){let{root:n}=t,i=(a,u)=>{if(!lt(a))return a;if(typeof a.$ref=="string"&&!q4.test(a.$ref)&&!u.has(a.$ref)){let c=Zs(n,a.$ref);if(c!==void 0){let{$ref:h,...l}=a,f=i(c,new Set([...u,h]));return Object.keys(l).filter(d=>!N4.has(d)).length?{allOf:[f,i(l,u)]}:Object.keys(l).length&&lt(f)?{...f,...l}:f}}return sf(a,c=>i(c,u))},s=i(lt(e)?e:{},new Set),r=a=>Object.fromEntries(Object.entries(a).map(([u,c])=>[u,i(c,new Set)])),o={...lt(n.$defs)&&{$defs:r(n.$defs)},...lt(n.definitions)&&{definitions:r(n.definitions)}};return lt(s)?{...o,...s}:s===!0?{}:{not:{}}}function ci(t,e,n=new Set){if(e===!1)return!1;if(!lt(e)||n.has(e))return!0;let i=new Set(n).add(e);if(typeof e.$ref=="string"){let{$ref:r,...o}=e,a=Zs(t.root,r);return(a===void 0||ci(t,a,i))&&ci(t,o,i)}let s=e.type;if(s!==void 0&&s!=="string"&&!(Array.isArray(s)&&s.includes("string"))||Array.isArray(e.enum)&&!e.enum.some(r=>typeof r=="string")||"const"in e&&typeof e.const!="string"||Array.isArray(e.allOf)&&!e.allOf.every(r=>ci(t,r,i)))return!1;for(let r of["anyOf","oneOf"])if(Array.isArray(e[r])&&!e[r].some(o=>ci(t,o,i)))return!1;return!(s===void 0&&["properties","items","prefixItems","minimum","maximum"].some(r=>r in e))}function Aa(t,e){return lt(e)&&e.type==="string"}var Sa=["string","number","integer","boolean","null","object","array"],k0=t=>t===null?"null":Array.isArray(t)?"array":typeof t=="string"?"string":typeof t=="boolean"?"boolean":typeof t=="number"?Number.isInteger(t)?"integer":"number":"object";function li(t,e,n=new Set){if(e===!1)return new Set;if(!lt(e))return new Set(Sa);if(n.has(e))return new Set;let i=new Set(n).add(e),s=(o,a)=>new Set([...o].filter(u=>a.has(u)));if(typeof e.$ref=="string"){let{$ref:o,...a}=e,u=Zs(t.root,o),c=u===void 0?new Set(Sa):li(t,u,i);return Object.keys(a).length?s(c,li(t,a,i)):c}let r;if("const"in e)r=new Set([k0(e.const)]);else if(Array.isArray(e.enum))r=new Set(e.enum.map(k0));else if(e.type!==void 0){let o=Array.isArray(e.type)?e.type:[e.type];r=new Set(o.flatMap(a=>a==="number"?["number","integer"]:Sa.includes(a)?[a]:[]))}else["properties","additionalProperties","required"].some(o=>o in e)?r=new Set(["object"]):["items","prefixItems"].some(o=>o in e)?r=new Set(["array"]):r=new Set(Sa);for(let o of["anyOf","oneOf"]){if(!Array.isArray(e[o]))continue;let a=new Set;for(let u of e[o])li(t,u,i).forEach(c=>a.add(c));r=s(r,a)}if(Array.isArray(e.allOf))for(let o of e.allOf)r=s(r,li(t,o,i));return r}var O4=["<|tool_call_start|>","<tool_call>"],B4=/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;function M0(t){let e=t.slice(1,-1),n="";for(let i=0;i<e.length;i++){let s=e[i];if(s!=="\\"||i+1===e.length){n+=s;continue}let r=e[++i];r==="n"?n+=`
`:r==="t"?n+="	":r==="r"?n+="\r":r==="u"&&/^[0-9a-fA-F]{4}$/.test(e.slice(i+1,i+5))?(n+=String.fromCharCode(parseInt(e.slice(i+1,i+5),16)),i+=4):n+=r}return n}function D4(t){let e="";for(let n=0;n<t.length;n++){let i=t[n];if(i==='"'||i==="'"){let r=R0(t,n,G4);if(r<0)return t;e+=JSON.stringify(M0(t.slice(n,r+1))),n=r;continue}let s=/^(True|False|None)\b/.exec(t.slice(n));if(s&&!/[\w.]/.test(t[n-1]??"")){e+=s[1]==="True"?"true":s[1]==="False"?"false":"null",n+=s[1].length-1;continue}e+=i}return e}function I4(t){let e=t.trim();if(e==="True"||e==="true")return!0;if(e==="False"||e==="false")return!1;if(e==="None"||e==="null")return null;if(B4.test(e))return Number(e);if(e.startsWith("[")||e.startsWith("{"))try{return JSON.parse(D4(e))}catch{return e}return e}function Ea(t){let e="",n=!1,i=!1,s=r=>!!r&&/[A-Za-z0-9_]/.test(r);for(let r=0;r<t.length;r++){let o=t[r];if(o==="\\"&&r+1<t.length){if(!n&&!i){e+=o;continue}let a=t[r+1];n&&a==="'"?e+="'":n&&a==='"'?e+='\\"':e+=o+a,r++;continue}if((n||i)&&o.charCodeAt(0)<32){e+=JSON.stringify(o).slice(1,-1);continue}if(o==='"')n?e+='\\"':(i=!i,e+=o);else if(o==="'")i?e+=o:(n=!n,e+='"');else if(!n&&!i&&(o==="T"||o==="F"||o==="N")&&!s(t[r-1])){let a=0;for(;r+a<t.length&&s(t[r+a]);)a++;let u=t.slice(r,r+a),c=[["True","true"],["False","false"],["None","null"]].find(([h])=>h.slice(0,a)===u);c?(e+=c[1].slice(0,a),r+=a-1):e+=o}else e+=o}return e}var L4=[["True","true"],["False","false"],["None","null"]],$0=t=>!!t&&/[A-Za-z0-9_]/.test(t);function Hi(){let t=!1,e=!1,n,i="",s=0,r=0,o=-1,a=0,u=0,c=(h,l,f,p)=>{let d="",m=h;for(;m<l;){let g=i[m];if(g==="\\"&&!p.single&&!p.double){d+=g,p.prev=g,m++;continue}if(g==="\\"){let w=i.slice(m+2,Math.min(m+6,l));if(m+1<l&&i[m+1]==="u"&&w.length<4&&/^[0-9a-fA-F]*$/.test(w))break;if(m+1<l){let v=i[m+1];p.single&&v==="'"?d+="'":p.single&&v==='"'?d+='\\"':d+=g+v,p.prev=v,m+=2;continue}if(!f)break}if((p.single||p.double)&&g.charCodeAt(0)<32)d+=JSON.stringify(g).slice(1,-1);else if(g==='"')p.single?d+='\\"':(p.double=!p.double,d+=g);else if(g==="'")p.double?d+=g:(p.single=!p.single,d+='"');else if(!p.single&&!p.double&&(g==="T"||g==="F"||g==="N")&&!$0(p.prev)){let w=0;for(;m+w<l&&$0(i[m+w]);)w++;let v=i.slice(m,m+w),x=L4.find(([k])=>k.slice(0,w)===v);if(!f&&x&&m+w===l)break;if(x){d+=x[1].slice(0,w),p.prev=v[w-1],m+=w;continue}d+=g}else d+=g;p.prev=g,m++}return{out:d,at:m}};return{add(h){for(let l=0;l<h.length;l++){let f=h[l];a=f==="\\"?a+1:0,/\s/.test(f)||(o=r+l,u=a)}r+=h.length,i+=h},read(h){let l=h?o+1:r;(h?u:a)%2&&l--;let f=l>s?i[l-1-s]:l===s?n:void 0;if(l>0&&/[\uD800-\uDBFF]/.test(f??"")&&l--,l<s)return null;let p={single:t,double:e,prev:n},d=c(0,l-s,!1,p);return{single:t,double:e,prev:n}=p,i=i.slice(d.at),s+=d.at,{added:d.out,rest:c(0,l-s,!0,{...p}).out}}}}function F0(t,e=!0){let n=Hi();n.add(t);let i=n.read(e);return i.added+i.rest}function z4(t,e){return t===null?e.has("null"):Array.isArray(t)?e.has("array"):typeof t=="boolean"?e.has("boolean"):typeof t=="number"?e.has("number")||e.has("integer"):typeof t=="object"&&e.has("object")}function tr(t,e){let n=()=>{let r=t.startsWith(`
`)?t.slice(1):t;return{value:r,json:JSON.stringify(r)}},i=t.startsWith(`
`)?t.slice(1):t,s=new Set([...e].filter(r=>r!=="string"));if(s.size&&t.startsWith(`
`)&&i.trim()===i&&i)try{let r=JSON.parse(i);if(!e.has("string")||z4(r,s))return{value:r,json:Ea(i)}}catch{}if(!e.has("string"))try{return{value:JSON.parse(i),json:Ea(i)}}catch{return{value:i,json:JSON.stringify(i)}}return n()}function er(t,e){let n=t?.properties.find(([i])=>i===e);return t&&n?li(t,n[1]):li({name:"",root:{},properties:[],required:[]},{})}var K4=/^\s*(?:,\s*[A-Za-z_]\w*\s*=|,?\s*\)|$)/,S0="<|tool_call_end|>",G4=/^\s*[,\]}:]/;function R0(t,e,n=K4,i=!0){let s=t[e],r=new RegExp(n.source.replace(/^\^/,""),"y"),o=-1;for(let a=e+1;a<t.length;a++)if(t[a]==="\\")a++;else if(t[a]===s){if(r.lastIndex=a+1,r.test(t))return a;o=a}return i?o:-1}function j4(t,e){let n=null,i=!1,s=0;for(let r=e;r<t.length;r++){let o=t[r];if(i)i=!1;else if(n!==null)o==="\\"?i=!0:o===n&&(n=null);else if(o==='"'||o==="'")n=o;else if(o==="["||o==="{")s++;else if((o==="]"||o==="}")&&--s===0)return r}return-1}var jt=t=>t===" "||t===`
`||t==="	"||t==="\r"||t==="\v"||t==="\f",A0=/[A-Za-z_]/,E0=/[A-Za-z0-9_.]/,U4=/[0-9.eE+-]/,W4=/[0-9a-fA-F]/,H4=["True","False","None","true","false","null"];function rf(t,e=!0){let n=t.map(hi),i=[],s="open",r="",o=!0,a,u=!1,c=!1,h=[],l=!1,f=!1,p=0,d=[],m="",g=Hi(),w="",v=[],x=_=>{let E=i.length-1;_&&!v[E]&&d.push({call:E,text:_})},k=()=>{if(!m)return;g.add(m),m="";let _=g.read(!1),E=_&&_.added+_.rest;if(E===null||!E.startsWith(w)){v[i.length-1]=!0;return}x(E.slice(w.length)),w=_.rest},y=_=>{let E=i[i.length-1];E.raw+=_,m+=_},b=()=>{k();let _=i[i.length-1],E=Ea(_.raw),C=E;try{C=JSON.parse(E)}catch{}_.args[_.key]=C,_.written.push(`${JSON.stringify(_.key)}:${E}`),_.key=null,_.raw=""},S=()=>{s="failed",h.length=0},$=_=>{if(_==="{")h.push({k:"dict",at:"open"});else if(_==="[")h.push({k:"list",at:"open",spaced:!1,absorbed:!1});else if(_==='"'||_==="'")h.push({k:"string",quote:_,escape:0});else if(_==="-")h.push({k:"number",at:0});else if(_>="0"&&_<="9")h.push({k:"number",at:_==="0"?1:2});else{let E=H4.find(C=>C[0]===_);if(!E)return!1;h.push({k:"word",word:E,n:1})}return!0},T=_=>{for(;;){let E=h[h.length-1],C=!1,F=!0;switch(E.k){case"string":if(E.escape===1)if(_===E.quote||"\\/bfnrt".includes(_))E.escape=0;else if(_==="u")E.escape=2;else return"no";else if(E.escape>1){if(!W4.test(_))return"no";E.escape=E.escape===5?0:E.escape+1}else _==="\\"?E.escape=1:_===E.quote&&(C=!0);break;case"number":{let P=_>="0"&&_<="9",D=_==="e"||_==="E",M=E.at,I=M===0?_==="0"?1:P?2:-1:M===1?_==="."?3:D?5:-1:M===2?P?2:_==="."?3:D?5:-1:M===3?P?4:-1:M===4?P?4:D?5:-1:M===5&&(_==="+"||_==="-")?6:P?7:-1;if(I>=0)E.at=I;else{if(U4.test(_)||!(M===1||M===2||M===4||M===7))return"no";C=!0,F=!1}break}case"word":if(_!==E.word[E.n])return"no";++E.n===E.word.length&&(C=!0);break;case"list":if(E.at==="after")if(jt(_))E.spaced||=!E.absorbed;else if(_===","&&!E.spaced)E.at="comma";else if(_==="]")C=!0;else return"no";else if(!jt(_)){if(E.at==="open"&&_==="]")C=!0;else if(!$(_))return"no"}break;case"dict":if(E.at==="after"){if(_===",")E.at="comma";else if(_==="}")C=!0;else if(!jt(_))return"no"}else if(E.at==="colon"){if(_===":")E.at="value0";else if(!jt(_))return"no"}else if(!jt(_))if(E.at==="open"&&_==="}")C=!0;else if(E.at==="value0"){if(!$(_))return"no";E.at="value"}else if(_==='"'||_==="'")h.push({k:"string",quote:_,escape:0}),E.at="key";else return"no";break}if(!C)return"more";h.pop();let R=E.k==="list"||E.k==="dict",N=h[h.length-1];if(!N)return l=R,F?"taken":"before";if(N.k==="list"?(N.at="after",N.spaced=!1,N.absorbed=R):N.k==="dict"&&(N.at=N.at==="key"?"colon":"after"),F)return"more"}},O=()=>{let _=i[i.length-1];if(!u&&a&&a.properties.length>0&&_.written.length===0)return S();x("}"),_.closed=!0,d.push({call:i.length-1,closed:!0}),s="called"},L=_=>{for(;;)switch(s){case"open":_==="["?s="space":S();return;case"space":if(jt(_))return;s="name",r="",o=!0;continue;case"name":{if(_==="("){if(a=n.find(E=>E.name===r),u=o&&r.length>0,c=a!==void 0,!u&&!c)return S();i.push({name:r,args:{},written:[],key:null,raw:"",closed:!1}),d.push({call:i.length-1,open:!0}),s="args";return}o&&=(r?E0:A0).test(_),r+=_,!o&&!n.some(E=>E.name.startsWith(r))&&S();return}case"args":if(jt(_))return;if(_===")")return O();s="key",r="",o=!0;continue;case"next":if(jt(_))return;s="key",r="",o=!0;continue;case"key":{if(_==="="){if(u&&=o&&r.length>0,c&&=a!==void 0&&a.properties.some(([C])=>C===r),!u&&!c)return S();let E=i[i.length-1];x(`${E.written.length?",":""}${JSON.stringify(r)}:`),E.key=r,E.raw="",g=Hi(),w="",s="value0";return}o&&=(r?E0:A0).test(_),r+=_,!(u&&o)&&!(c&&a?.properties.some(([E])=>E.startsWith(r)))&&S();return}case"value0":{let E=i[i.length-1],C=a?.properties.find(([F])=>F===E.key)?.[1];if(c&&a&&Aa(a,C)&&_!=='"'&&_!=="'"&&(c=!1),!u&&!c||!$(_))return S();y(_),s="value";return}case"value":{let E=T(_);if(E==="no")return S();if(E!=="before"&&y(_),E==="more"||(s="after",f=!1,l||b(),E==="taken"))return;continue}case"after":if(jt(_)){l?y(_):f=!0;return}if(_===","&&!f){l&&b(),s="next";return}return _===")"?(l&&b(),O()):S();case"called":_===","&&e?s="space":jt(_)?s="spaced":_==="]"?s="end":S();return;case"spaced":_==="]"?s="end":jt(_)||S();return;case"end":if(_!==S0[p])return S();++p===S0.length&&(s="done");return;case"done":return S();case"failed":return}};return{push(_){d=[];for(let E=0;E<_.length&&s!=="failed";E++)L(_[E]);return(s==="value"||s==="after"&&l)&&k(),s==="failed"?[]:d},calls:i,get failed(){return s==="failed"}}}function Q4(t){if(t.closed)return{name:t.name,args:t.args,json:`{${t.written.join(",")}}`};let e=t.key===null?[]:[`${JSON.stringify(t.key)}:${F0(t.raw,!1)}`];return{name:t.name,args:t.args,partial:`{${[...t.written,...e].join(",")}`}}function V4(t){let e=Ea(t.trim());try{return{value:JSON.parse(e),json:e}}catch{let n=I4(t);return{value:n,json:/^\s*[[{]/.test(t)?e:JSON.stringify(n)}}}function X4(t){let e=[],n=/([A-Za-z_][\w.-]*)\(/g,i;for(;i=n.exec(t);){let s={},r=[],o=(l,f,p=JSON.stringify(f))=>{s[l]=f,r.push(`${JSON.stringify(l)}:${p}`)},a=(l,f)=>{let p=V4(f);o(l,p.value,p.json)},u=i.index+i[0].length,c=!1;for(;;){let l=/^\s*([A-Za-z_]\w*)\s*=\s*/.exec(t.slice(u));if(!l)break;u+=l[0].length;let f=t[u],p;if(f==='"'||f==="'"){if(p=R0(t,u),p<0){u=t.length,c=!0;break}o(l[1],M0(t.slice(u,p+1)))}else if(f==="["||f==="{"){if(p=j4(t,u),p<0){c=!0;break}a(l[1],t.slice(u,p+1))}else{let m=/^[^,)]*/.exec(t.slice(u))?.[0]??"";p=u+m.length-1,a(l[1],m)}u=p+1;let d=/^\s*,/.exec(t.slice(u));if(!d)break;u+=d[0].length}if(e.push({name:i[1],args:s,json:`{${r.join(",")}}`}),c)break;let h=t.indexOf(")",u);if(h<0)break;n.lastIndex=h+1}return e}function Y4(t,e,n){for(let i=e;i<t.length;i++){let s=t[i];if(s==='"'){for(i++;i<t.length&&t[i]!=='"';i++)t[i]==="\\"&&i++;if(i>=t.length)return-1}else if(s==="<"&&t.startsWith("</tool_call>",i)&&(!n||n(i)))return i}return-1}var C0=new Set(["<tool_call>","</tool_call>"]);function fi(t,e,n,i){let s=null;for(let r of n){let o=t.indexOf(r,e);if(i&&C0.has(r))for(;o>=0&&!i(o);)o=t.indexOf(r,o+1);o>=0&&(s===null||o<s.at)&&(s={at:o,needle:r})}return s}var J4=/<function=([^>\n]+)>/y,T0=/<parameter=([^>\n]+)>/y,Ta=/\s*\{/y,In=`
</parameter>
`;function Ma(t,e,n){if(!n.length)return t.length;let i=Math.max(...n.map(s=>s.length));for(let s=Math.min(t.length-e,i-1);s>0;s--){let r=t.slice(t.length-s);if(n.some(o=>o.startsWith(r)))return t.length-s}return t.length}function Z4(t){let e=t.startsWith(`
`)?t.slice(1):t;return F0(e.slice(0,Ma(e,0,[In])),!1)}function e$(t,e,n,i,s){let r=[],o=e;if(Ta.lastIndex=e,Ta.test(t))return null;for(;;){let a=fi(t,o,["<function=","</tool_call>"],s);if(!a)return r.length?{calls:r,end:t.length}:null;if(a.needle==="</tool_call>")return r.length?{calls:r,end:a.at+a.needle.length}:null;let u=J4;u.lastIndex=a.at;let c=u.exec(t);if(!c){o=a.at+1;continue}let h=c[1].trim(),l=i.find(x=>x.function.name===h),f=l&&hi(l),p={},d=[],m=null,g=!1;for(o=a.at+c[0].length;;){let x=fi(t,o,["<parameter=","</function>","</tool_call>"],s);if(!x){o=t.length;break}if(x.needle!=="<parameter="){g=!0,o=x.needle==="</function>"?x.at+x.needle.length:x.at;break}T0.lastIndex=x.at;let k=T0.exec(t);if(!k){o=x.at+1;continue}let y=k[1].trim(),b=x.at+k[0].length,S=t.indexOf(In,b);if(S<0){m={key:y,raw:t.slice(b)},o=t.length;break}let $=tr(t.slice(b,S),er(f,y));p[y]=$.value,d.push(`${JSON.stringify(y)}:${$.json}`),o=S+In.length}let w={name:h,args:p},v=m!==null&&!er(f,m.key).has("string");if(!g&&(n||v)){if(m){let x=m.raw.startsWith(`
`)?m.raw.slice(1):m.raw;d.push(`${JSON.stringify(m.key)}:${v?Z4(m.raw):JSON.stringify(x).slice(0,-1)}`)}w.partial=`{${d.join(",")}`}else{if(m){let x=tr(m.raw.endsWith(`
`)?m.raw.slice(0,-1):m.raw,er(f,m.key));p[m.key]=x.value,d.push(`${JSON.stringify(m.key)}:${x.json}`)}w.json=`{${d.join(",")}}`}if(r.push(w),o>=t.length)return{calls:r,end:t.length}}}function P0(t,e=!1,n=[],i,s=!0){let r=[],o=0;for(;;){let a=fi(t,o,["<tool_call>","<|tool_call_start|>"],i);if(!a)return{calls:r,rejected:!1};let u=a.at+a.needle.length;if(a.needle==="<|tool_call_start|>"){let d=rf(n,s);return d.push(t.slice(u)),d.failed?{calls:[],rejected:!0}:{calls:[...r,...d.calls.map(Q4)],rejected:!1}}let c=e$(t,u,e,n,i);if(c){r.push(...c.calls),o=c.end;continue}Ta.lastIndex=u;let h=Ta.test(t),l=h?Y4(t,u,i):fi(t,u,["</tool_call>"],i)?.at??-1,f=l<0;if(o=f?t.length:l+12,f&&e)continue;let p=t.slice(u,f?t.length:l).trim();try{let d=JSON.parse(p),m=typeof d.arguments=="string"?JSON.parse(d.arguments):d.arguments??d.parameters??{};r.push({name:d.name,args:m})}catch{h||r.push(...X4(p))}}}function t$(t,e){let n=Math.max(...e.map(i=>i.length));for(let i=Math.min(t.length,n-1);i>0;i--){let s=t.slice(-i);if(e.some(r=>r.startsWith(s)))return i}return 0}function q0(t={}){let e=t.markers??O4,n=(t.format??"lfm3")!=="lfm2",i=n?2:0,s=(d,m)=>{let g=0;for(;g<i&&d[m-1-g]===`
`;)g++;return g},r="",o=[],a=null,u="",c=[],h=0,l=-1,f=d=>!n||o.includes(d),p=(d,m)=>n?Vs(d,o.filter(g=>g<d.length),(g,w)=>t.onTag?.(m+g,m+w)):d;return{push(d,m=[]){if(h+=d.length,l=-1,a!==null)return o.push(...m.map(b=>b+a.length)),a+=d,u=d,c=[...m],"";u="",c=[],o.push(...m.map(b=>b+r.length)),r+=d;let g=fi(r,0,e,f);if(g){let b=h-r.length,S=p(r.slice(0,g.at-s(r,g.at)),b);return t.onTag?.(b+g.at,b+g.at+g.needle.length),a=u=r.slice(g.at),o=o.filter($=>$>=g.at).map($=>$-g.at),c=[...o],r="",S}let w=e.filter(b=>n&&C0.has(b)),v=Math.max(t$(r,e.filter(b=>!w.includes(b))),...o.filter(b=>w.some(S=>S.length>r.length-b&&S.startsWith(r.slice(b)))).map(b=>r.length-b));v&&(l=h-v);let x=v+s(r,r.length-v),k=r.slice(0,r.length-x),y=p(k,h-r.length);return r=r.slice(k.length),o=o.filter(b=>b>=k.length).map(b=>b-k.length),y},get pending(){return l},flush(){let d=a===null?p(r,h-r.length):r;return r="",l=-1,{text:d,markup:a,isTag:n?m=>o.includes(m):void 0,tags:n?[...o]:[]}},get added(){return u},get addedTags(){return c}}}function N0(t,e,n){return e!=="lfm3"||!n?t:t.map(i=>i.role==="assistant"&&i.tool_calls?.length&&!i.content?{...i,content:" "}:i)}var Fa="<tool_call>",Ln="</tool_call>",O0="<|tool_call_start|>",B0="</function>",D0=t=>JSON.stringify(t).slice(1,-1),n$=(t,e)=>e>0&&/[\uD800-\uDBFF]/.test(t[e-1]??"")?e-1:e;function I0(t){let e=[],n=new Set,i=0,s=_=>!t.tokenTags||n.has(i+_),r=[Fa,Ln],o=(_,E,C)=>fi(_,E,C,s),a=(_,E,C)=>{if(!t.tokenTags)return Ma(_,E,C);let F=Ma(_,E,C.filter(R=>!r.includes(R)));for(let R=E;R<F;R++)s(R)&&C.some(N=>r.includes(N)&&N.length>_.length-R&&N.startsWith(_.slice(R)))&&(F=R);return F},u={at:"out"},c="",h=0,l=[],f=[],p="",d="",m=!1,g=Hi(),w="",v=()=>{p=d=w="",m=!1,g=Hi()},x=_=>{if(!m){if(!_.startsWith(d)){m=!0;return}y(_.slice(d.length)),d=_}},k=_=>{if(p+=_,m)return;g.add(_);let E=g.read(!0),C=E&&E.added+E.rest;if(C===null||!C.startsWith(w)){m=!0;return}y(C.slice(w.length)),d+=C.slice(w.length),w=E.rest},y=_=>{let E=e[e.length-1];!E||!_||(E.arguments+=_,f.push({index:e.length-1,function:{arguments:_}}))},b=_=>{if(!t.parallel&&e.length)return u={at:"done"},!1;let E={id:t.newId(),name:_,arguments:"{",closed:!1};return e.push(E),f.push({index:e.length-1,id:E.id,type:"function",function:{name:_,arguments:"{"}}),!0},S=()=>{y("}");let _=e[e.length-1];_&&(_.closed=!0)},$=()=>(e[e.length-1]?.arguments.length??0)>1?",":"",T=_=>{let E=t.tools.find(C=>C.function.name===e[e.length-1]?.name);return er(E&&hi(E),_)},O=_=>{if(u.at!=="lfm2")return;let E=u.first;for(let C of u.reader.push(_))if(C.open){if(!b(u.reader.calls[C.call].name))return}else if(C.closed){let F=e[E+C.call];F&&(F.closed=!0)}else e.length===E+C.call+1&&y(C.text)},L=()=>{switch(u.at){case"out":{let _=o(c,h,[Fa,O0]);return _?(h=_.at+_.needle.length,_.needle===Fa?u={at:"block",functions:0}:(u={at:"lfm2",reader:rf(t.tools,t.parallel),first:e.length},O(c.slice(h)),h=c.length),u.at==="block"):(h=a(c,h,[Fa,O0]),!1)}case"block":{if(u.functions===0){let C=h;for(;C<c.length&&/\s/.test(c[C]);)C++;if(C===c.length)return h=C,!1;if(c[C]==="{")return u={at:"done"},!1}let _=o(c,h,["<function=",Ln]);if(!_)return h=a(c,h,["<function=",Ln]),!1;if(_.needle===Ln)return u=u.functions?{at:"out"}:{at:"done"},h=_.at+Ln.length,u.at==="out";let E=/^<function=([^>\n]+)>/.exec(c.slice(_.at));return E?(u.functions++,h=_.at+E[0].length,b(E[1].trim())?(u={at:"function"},!0):!1):/^<function=[^>\n]*$/.test(c.slice(_.at))?!1:(h=_.at+1,!0)}case"function":{let _=o(c,h,["<parameter=",B0,Ln]);if(!_)return h=a(c,h,["<parameter=",B0,Ln]),!1;if(_.needle!=="<parameter=")return S(),h=_.at+_.needle.length,t.parallel?u=_.needle===Ln?{at:"out"}:{at:"block",functions:1}:u={at:"done"},u.at!=="done";let E=/^<parameter=([^>\n]+)>/.exec(c.slice(_.at));if(!E)return/^<parameter=[^>\n]*$/.test(c.slice(_.at))?!1:(h=_.at+1,!0);let C=_.at+E[0].length;if(C>=c.length)return!1;let F=E[1].trim(),R=T(F),N=R.has("string")?R.size===1?"string":"whole":"json",P=N!=="whole"&&c[C]===`
`?C+1:C;return N==="string"&&y(`${$()}${JSON.stringify(F)}:"`),N==="json"&&(y(`${$()}${JSON.stringify(F)}:`),v()),u={at:"parameter",key:F,mode:N,start:P,sent:P},h=P,!0}case"parameter":{let _=o(c,h,[In]);if(_){let E=l.join("")+c.slice(u.start,_.at);return l=[],u.mode==="string"?y(`${D0(E.slice(u.sent-u.start))}"`):u.mode==="json"?(p+=c.slice(u.sent,_.at),x(tr(`
${p}`,T(u.key)).json)):y(`${$()}${JSON.stringify(u.key)}:${tr(E,T(u.key)).json}`),h=_.at+In.length,u={at:"function"},!0}if(u.mode!=="whole"){let E=n$(c,a(c,u.sent,[In]));E>u.sent&&(u.mode==="string"?y(D0(c.slice(u.sent,E))):k(c.slice(u.sent,E)),u.sent=E)}return h=Math.max(u.start,c.length-In.length),!1}case"lfm2":case"done":return!1}};return{push(_,E=[]){if(f=[],u.at==="lfm2")return O(_),f;for(let F of E)n.add(i+c.length+F);for(c+=_;L(););u.at==="parameter"&&u.mode==="whole"&&h>u.start&&(l.push(c.slice(u.start,h)),u.start=h),u.at==="parameter"&&u.mode!=="whole"&&(u.start=u.sent);let C=u.at==="parameter"?Math.min(h,u.start):h;return C>0&&(i+=C,c=c.slice(C),h-=C,"start"in u&&(u.start-=C),"sent"in u&&(u.sent-=C)),f},calls:e}}var dt=t=>new Je("unsupported-parameter",t);function Ye(t,e,n={}){let i=t[e];if(i!=null){if(typeof i!="number"||!Number.isFinite(i))throw new TypeError(`${e} must be a number.`);if(n.integer&&!Number.isSafeInteger(i))throw new RangeError(`${e} must be an integer.`);if(n.min!==void 0&&i<n.min||n.max!==void 0&&i>n.max)throw new RangeError(`${e} must be between ${n.min??"-\u221E"} and ${n.max??"\u221E"}.`);if(n.positive&&!(i>0))throw new RangeError(`${e} must be greater than 0.`);return i}}function i$(t,e){if(!Array.isArray(t)||!t.some(r=>r?.type==="image_url"))return Ra(t);if(!e)throw dt("This model doesn't read images: pick one whose models.list() entry has supports.images.");let n=[],i=!1,s=!1;for(let r of t)if(r?.type==="image_url"){let o=r.image_url?.url;if(typeof o!="string"||!/^(https?:|data:)/i.test(o))throw new TypeError("An image_url part's url must be an http(s) URL or a base64 data URL.");let a=r.image_url?.detail;if(a!==void 0&&a!=="auto"&&a!=="low"&&a!=="high")throw new TypeError('image_url.detail must be "auto", "low" or "high".');n.push({type:"image",image:o,...a&&a!=="auto"&&{detail:a}}),i=!0,s=!0}else if(r?.type==="text"&&typeof r.text=="string"){let o=(i&&!s?`
`:"")+r.text,a=n[n.length-1];a?.type==="text"?a.text+=o:n.push({type:"text",text:o}),i||=o!=="",s=!1}else throw dt(`Content parts of type "${String(r?.type)}" aren't supported: text and image_url are.`);return n}function Ra(t){if(t==null)return"";if(typeof t=="string")return t;if(!Array.isArray(t))throw new TypeError("A message's content must be a string or an array of parts.");return t.map(e=>{if(e?.type==="text"&&typeof e.text=="string")return{type:"text",text:e.text};throw dt(`Content parts of type "${String(e?.type)}" aren't supported: the models read text only.`)})}function s$(t){if(typeof t=="string")return t;if(t===void 0)throw new TypeError("A tool call's function.arguments is required.");return JSON.stringify(t)}function G0(t,e){return{role:"assistant",content:t,tool_calls:e.map(n=>({id:n.id,type:"function",function:{name:n.name,arguments:n.args}}))}}function r$(t,e=!1){if(!Array.isArray(t)||t.length===0)throw new TypeError("messages must be a non-empty array.");let n=[];for(let i of t){if(i&&typeof i=="object"&&!("content"in i)&&(i.role!=="assistant"||!("tool_calls"in i)))throw new TypeError(i.role==="assistant"?"Assistant message must contain either 'content' or 'tool_calls'!":"All non-assistant messages must contain 'content'");let s=i?.name,r=typeof s=="string"&&s?{name:s}:{};switch(i?.role){case"system":case"developer":n.push({role:"system",content:Ra(i.content),...r});break;case"user":n.push({role:"user",content:i$(i.content,e),...r});break;case"tool":n.push({role:"tool",content:Ra(i.content),...i.tool_call_id&&{tool_call_id:i.tool_call_id},...r});break;case"assistant":{let o=Ra(i.content),a=(i.tool_calls??[]).map(c=>{if(c?.type!=="function"||typeof c.function?.name!="string")throw dt("Assistant tool calls must be function calls.");return{id:c.id,name:c.function.name,args:s$(c.function.arguments)}}),u={...a.length?G0(o,a):{role:"assistant",content:o},...r};n.push(i.reasoning_content?{...u,reasoning_content:i.reasoning_content}:u);break}default:throw dt(`Messages with role "${String(i?.role)}" aren't supported.`)}}return n}function o$(t){if(!(t==null||t===!1)){if(t===!0||t==="content")return t;if(t==="reasoning_content")return"reasoning";throw new TypeError('Invalid continue_final_message: expected a boolean, "content" or "reasoning_content"')}}function a$(t){return t.map(e=>{if(e?.type!=="function"||typeof e.function?.name!="string")throw dt(`Tools of type "${String(e?.type)}" aren't supported: only "function".`);return{type:"function",function:{name:e.function.name,description:e.function.description??"",parameters:e.function.parameters??{}}}})}function u$(t,e){if(t==null||t==="auto")return"auto";if(t==="none")return"none";if(t==="required"){if(!e.length)throw new TypeError('tool_choice "required" needs tools.');return"required"}let n=t;if(n?.type==="function"&&typeof n.function?.name=="string"){let s=n.function.name;if(!e.some(r=>r.function.name===s))throw new TypeError(`tool_choice names "${s}", which isn't in tools.`);return{name:s}}let i=t;if(i?.type==="allowed_tools"){let{mode:s,tools:r}=i.allowed_tools??{};if(s!=="auto"&&s!=="required"||!Array.isArray(r))throw new TypeError("allowed_tools requires mode auto or required and a tools array.");let o=r.map(a=>{if(a?.type!=="function"||typeof a.function?.name!="string")throw new TypeError("allowed_tools entries must have type function and a name.");return a.function.name});for(let a of o)if(e.filter(u=>u.function.name===a).length!==1)throw new TypeError(`tool_choice function name must match exactly one supplied tool: ${a}`);if(!o.length){if(s==="required")throw new TypeError("Required allowed_tools must contain at least one function.");return"none"}return{mode:s,names:o}}throw dt(`tool_choice ${JSON.stringify(t)} isn't supported.`)}function c$(t){let e=Ye(t,"reasoning_budget_tokens",{min:-1,integer:!0})??Ye(t,"thinking_budget_tokens",{min:-1,integer:!0});return e===-1?void 0:e}function l$(t,e,n,i){let s=t.reasoning_budget_message;if(s==null)return n?i?e.budgetToolMessage??e.budgetMessage:e.budgetMessage:void 0;if(typeof s!="string")throw new TypeError("reasoning_budget_message must be a string.");return s||void 0}function h$(t,e,n){return!!n&&(t.reasoning_budget_message===void 0||t.reasoning_budget_message===null)&&e.budgetCloses===!0}function f$(t){let e=t.reasoning_effort;if(e!=null){if(typeof e!="string")throw new TypeError("reasoning_effort must be a string.");return e}}function p$(t){let e=t.chat_template_kwargs;if(e==null)return{variables:{},enableThinking:void 0};if(typeof e!="object"||Array.isArray(e))throw new TypeError("chat_template_kwargs must be an object.");let n=e,i=n.enable_thinking;if(i!=null&&typeof i!="boolean")throw new TypeError("chat_template_kwargs.enable_thinking must be a boolean.");return{variables:n,enableThinking:i??void 0}}function j0(t,e,n){let i=(n?e.thinkingSampling??e.sampling:e.sampling)??{},s={temperature:Ye(t,"temperature",{min:0,max:2}),top_k:Ye(t,"top_k",{min:0,integer:!0}),top_p:Ye(t,"top_p",{min:0,max:1}),min_p:Ye(t,"min_p",{min:0,max:1}),repetition_penalty:Ye(t,"repetition_penalty",{positive:!0}),presence_penalty:Ye(t,"presence_penalty",{min:-2,max:2}),frequency_penalty:Ye(t,"frequency_penalty",{min:-2,max:2}),repeat_last_n:Ye(t,"repeat_last_n",{min:-1,integer:!0})},r={...i};for(let[o,a]of Object.entries(s))a!==void 0&&(r[o]=a);return r}function d$(t){if(t==null)return;let e=t;if(e.type!=="text"){if(e.type==="json_object")return{type:"object"};if(e.type==="json_schema"){let n=e.json_schema?.schema??{};if(typeof n!="object"||n===null||Array.isArray(n))throw new Je("invalid-schema","response_format.json_schema.schema must be a JSON Schema object.");return $a(n)}throw dt(`response_format type "${String(e.type)}" isn't supported.`)}}function U0(t){if(t==null)return;if(typeof t!="object"||Array.isArray(t))throw new TypeError("logit_bias must be an object of token ids to numbers.");let e={};for(let[n,i]of Object.entries(t)){if(!/^\d+$/.test(n))throw new TypeError(`logit_bias's keys are token ids: ${JSON.stringify(n)} isn't one.`);if(typeof i!="number"||!(i>=-100&&i<=100))throw new TypeError("logit_bias's values are numbers from -100 to 100.");i!==0&&(e[n]=i)}return Object.keys(e).length?e:void 0}function CM(t){if(!t||typeof t!="object")throw new TypeError("The request must be an object.");let e=t;if(typeof e.model!="string"||!e.model)throw new TypeError("model is required.");let n=e.model,i=ri(n);if(!i)throw new Je("model-not-supported",`${n} isn't a model webgllm runs (see models.list()).`);let s=Ye(e,"n",{min:1,integer:!0});if(s!==void 0&&s>1)throw dt("n > 1 isn't supported: one choice per request.");if(e.logprobs!==void 0&&e.logprobs!==null&&typeof e.logprobs!="boolean")throw new TypeError("logprobs must be a boolean.");let r=e.logprobs===!0,o=Ye(e,"top_logprobs",{min:0,max:20,integer:!0});if(o!==void 0&&!r)throw new TypeError("top_logprobs needs logprobs: true.");let a=U0(e.logit_bias);if(e.audio||Array.isArray(e.modalities)&&e.modalities.some(C=>C!=="text"))throw dt("Only text output is supported.");if(e.prediction)throw dt("Predicted outputs aren't supported.");let u=r$(e.messages,i.supports.input.includes("image"));if(e.add_generation_prompt!==void 0&&e.add_generation_prompt!==null&&typeof e.add_generation_prompt!="boolean")throw new TypeError("add_generation_prompt must be a boolean.");let c=e.add_generation_prompt??!0,h=o$(e.continue_final_message);if(h===void 0&&u.at(-1)?.role==="assistant"){if(u.at(-2)?.role==="assistant")throw new TypeError("Cannot have 2 or more assistant messages at the end of the list.");h=!0,c=!1}if(h!==void 0&&c)throw new TypeError("Cannot set both add_generation_prompt and continue_final_message to true.");if(h!==void 0&&u.at(-1)?.role==="assistant"&&u.at(-1)?.tool_calls?.length)throw new TypeError("Cannot continue an assistant message that contains tool calls.");if(e.tools!==void 0&&e.tools!==null&&!Array.isArray(e.tools))throw new TypeError("tools must be an array.");let l=a$(e.tools??[]);if(l.length&&!i.supports.capabilities.includes("tools"))throw dt(`${n} doesn't take tools.`);let f=u$(e.tool_choice,l),p=l,d=f$(e),m=c$(e),g=p$(e),w=d==="none"||d==="off"?!1:g.enableThinking,v=w??i.reasoning!==void 0,x=g.variables,k=i.reasoning?m:void 0,y=Ye(e,"max_completion_tokens",{min:0,integer:!0})??Ye(e,"max_tokens",{min:0,integer:!0}),b=Ye(e,"seed",{integer:!0}),S=typeof e.stop=="string"?[e.stop]:e.stop;if(S!=null&&(!Array.isArray(S)||S.some(C=>typeof C!="string")))throw new TypeError("stop must be a string or an array of strings.");let $=(S??[]).filter(Boolean),T=d$(e.response_format),O=l$(e,i,k,Ca({tools:p,outputSchema:T,toolChoice:f})),L=h$(e,i,k),_=f==="auto"||f==="none"||typeof f=="object"&&"mode"in f&&f.mode==="auto";if(T&&p.length&&!_)throw new TypeError("response_format can't be combined with a required or named tool_choice: the reply is either the call or the JSON.");if(e.cache_prompt!==void 0&&e.cache_prompt!==null&&typeof e.cache_prompt!="boolean")throw new TypeError("cache_prompt must be a boolean.");if(e.repair_tool_calls!==void 0&&e.repair_tool_calls!==null&&typeof e.repair_tool_calls!="boolean")throw new TypeError("repair_tool_calls must be a boolean.");let E={chat:u,tools:p,sampling:j0(e,i,v),...w!==void 0&&{thinking:w},...Object.keys(x).length&&{templateVariables:x},...d!==void 0&&{reasoningEffort:d},...h!==void 0&&{continueFinalMessage:h},...!c&&h===void 0&&{addGenerationPrompt:!1},...k!==void 0&&w!==!1&&{thinkingBudgetTokens:k},...k!==void 0&&w!==!1&&O!==void 0&&{thinkingBudgetMessage:O},...k!==void 0&&w!==!1&&L&&{thinkingBudgetCloses:!0},...T&&{outputSchema:T},...y!==void 0&&{maxTokens:y},...$.length&&{stop:$},...b!==void 0&&{seed:b},...f!=="auto"&&{toolChoice:f},...typeof e.parallel_tool_calls=="boolean"&&{parallelToolCalls:e.parallel_tool_calls},...e.cache_prompt===!1&&{cachePrompt:!1},...r&&{logprobs:r,...o!==void 0&&{topLogprobs:o}},...a&&{logitBias:a}};return{model:n,stream:e.stream===!0,includeUsage:e.stream_options?.include_usage===!0,logprobs:r,generate:E,parseTools:Ca({tools:p,outputSchema:T,toolChoice:f}),parallelToolCalls:e.parallel_tool_calls!==!1,repairToolCalls:e.repair_tool_calls===!0}}var L0="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";function m$(t){let e=crypto.getRandomValues(new Uint8Array(24)),n=t;for(let i of e)n+=L0[i%L0.length];return n}function Ca(t){return(t.tools?.length??0)>0&&!t.outputSchema&&(t.toolChoice??"auto")!=="none"}function of(t){let e=[],n=[],i=0,s=Qs({...t.format&&{format:t.format},onTag:(h,l)=>{e.push([h,l])},onThought:(h,l)=>{let f=n[n.length-1];f&&f[1]===h?f[1]=l:n.push([h,l])},onAnswer:h=>{i=h}}),r=t.parseTools?q0({...t.format&&{format:t.format},onTag:(h,l)=>{e.push([i+h,i+l])}}):null,o=t.newId??(()=>m$("call_")),a=r&&t.streamToolCalls?I0({tools:t.tools??[],parallel:t.parallelToolCalls!==!1,newId:o,tokenTags:(t.format??"lfm3")!=="lfm2"}):null,u=0,c=(h,l)=>{for(let f of h)if(f.kind==="thinking")l.push({reasoning_content:f.text});else{let p=i+u;u+=f.text.length;let d=r?r.push(f.text,f.tags):f.tags?Vs(f.text,f.tags,(m,g)=>{e.push([p+m,p+g])}):f.text;if(d&&l.push({content:d}),a&&r?.added)for(let m of a.push(r.added,r.addedTags))l.push({tool_call:m})}return l};return{outside(h){let l=h,f=[s.pending,r&&r.pending>=0?i+r.pending:-1].filter(p=>p>=0);for(let p of f)l>p&&(l=p);for(let p=e.length-1;p>=0;p--){let[d,m]=e[p];if(m<=l)break;d<l&&(l=d)}return l},get reasoning(){return n},push(h,l){return c(s.push(h,l),[])},finish(h){let l=c(s.flush(),[]).filter(g=>!("tool_call"in g)),f=[],p,d,m=h.finishReason==="length";if(r){let{text:g,markup:w,isTag:v,tags:x}=r.flush();g&&l.push({content:g});let k=w?P0(w,m,t.tools,v,t.parallelToolCalls!==!1):null;f=k?.calls??[],w&&(f.length===0&&!m||k?.rejected)&&(p=w,d=Vs(w,x))}return{deltas:l,calls:f,...p!==void 0&&{malformed:p,malformedText:d??p},finishReason:h.finishReason}},toolCalls(h){let l=t.parallelToolCalls===!1?h.slice(0,1):h,f=a?.calls??[],p=[];for(let d=0;d<Math.max(l.length,f.length);d++){let m=l[d],g=m&&(m.partial??m.json??JSON.stringify(m.args)),w=f[d];if(!w){m&&p.push({id:o(),type:"function",function:{name:m.name,arguments:g}});continue}let v=w.arguments;m?.name===w.name&&g!==void 0&&!(w.closed&&g$(w.arguments,m.args))&&g.startsWith(w.arguments)&&(v=g),p.push({id:w.id,type:"function",function:{name:w.name,arguments:v}})}return p},unsent(h){let l=a?.calls??[],f=[];return h.forEach((p,d)=>{let m=l[d];if(m?.id!==p.id){f.push({index:d,id:p.id,type:"function",function:{...p.function}});return}let g=p.function.arguments.startsWith(m.arguments)?p.function.arguments.slice(m.arguments.length):"";g&&f.push({index:d,function:{arguments:g}})}),f}}}function g$(t,e){try{return JSON.stringify(JSON.parse(t))===JSON.stringify(e)}catch{return!1}}function W0(t,e=[]){let n=[t,...e],i=o=>n.reduce((a,u)=>a+o(u),0),s=i(o=>o.inputTokens),r=i(o=>o.outputTokens);return{prompt_tokens:s,completion_tokens:r,total_tokens:s+r,prompt_tokens_details:{cached_tokens:i(o=>o.cachedTokens)},completion_tokens_details:{reasoning_tokens:i(o=>o.thinkingTokens??0)}}}function PM(t,e){return e==="length"?"length":t.length?"tool_calls":e}var w$={type:"object",properties:{},additionalProperties:!1};function H0(t,e){if(typeof e!="object")return t;let n="name"in e?[e.name]:e.names;return t.filter(i=>n.includes(i.function.name))}function z0(t,e){if(typeof e!="object")return"any";let n=t.map(i=>i.function.name);return n.length===1?{name:n[0]}:{mode:"required",names:n}}async function qM(t,e,n,i,s){let r=[];if(i==="length")return r;let o=H0(n,s);for(let[a,u]of t.entries()){let c=o.find(l=>l.function.name===u.name);if(!c){r.push({index:a,problem:"unknown-tool",choice:z0(o,s),draft:u});continue}let h=!0;try{h=await w0(c.function.parameters??w$,u.args)}catch{}h||r.push({index:a,problem:"invalid-arguments",choice:{name:u.name},draft:u})}return e!==void 0&&t.length===0&&o.length>0&&r.push({index:0,problem:"malformed",choice:z0(o,s),markup:e}),r}function NM(t,e){let{thinkingBudgetTokens:n,thinkingBudgetMessage:i,thinkingBudgetCloses:s,...r}=t.generate,o=pn(t.model),a=H0(t.generate.tools,t.generate.toolChoice).map(l=>l.function.name).join(", "),u=e.problem==="malformed"?{role:"assistant",content:e.markup}:G0("",[{...e.draft,id:"call_0"}]),c=e.problem==="invalid-arguments"?`The arguments of that ${e.draft.name} call don't match its parameters. Call ${e.draft.name} again with arguments that do.`:e.problem==="unknown-tool"?t.generate.tools.some(l=>l.function.name===e.draft.name)?`${e.draft.name} can't be called here. Call one of these instead: ${a}.`:`There's no tool named ${e.draft.name}. Call one of these instead: ${a}.`:`That tool call couldn't be read. Call one of these tools again: ${a}.`,h=t.generate.thinking!==!1&&o.reasoning?.budget;return{...r,chat:[...t.generate.chat,u,{role:"user",content:c}],toolChoice:e.choice,...h&&{thinkingBudgetTokens:0}}}var K0=(t,e)=>e>0&&t>0?t*1e3/e:0;function Q0(t){return{first_token_ms:t.firstTokenMs,prompt_ms:t.promptMs,decode_ms:t.decodeMs,prompt_tokens_per_second:K0(t.inputTokens-t.cachedTokens,t.promptMs),decode_tokens_per_second:K0(t.outputTokens-1,t.decodeMs),...t.imagesMs!==void 0&&{images_ms:t.imagesMs}}}function OM(t,e=!1){let n=!1,i=[],s=(r,o=null)=>(n||(n=!0,r={role:"assistant",...r}),{id:t.id,object:"chat.completion.chunk",created:t.created,model:t.model,choices:[{index:0,delta:r,finish_reason:o,logprobs:e?{content:i.splice(0),refusal:null}:null}]});return{logprobs:r=>{r&&i.push(...r)},delta:r=>s("tool_call"in r?{tool_calls:[r.tool_call]}:r),finish(r,o){let a=s({},r);return o?{...a,timings:o}:a},usage(r,o){return{id:t.id,object:"chat.completion.chunk",created:t.created,model:t.model,choices:[],usage:r,timings:o}}}}function BM(t,e,n,i,s,r=[],o){let a="",u="";for(let c of e)"content"in c?a+=c.content:u+=c.reasoning_content;return{id:t.id,object:"chat.completion",created:t.created,model:t.model,choices:[{index:0,message:{role:"assistant",content:a||!n.length?a:null,...u&&{reasoning_content:u},...n.length&&{tool_calls:n},refusal:null},finish_reason:i,logprobs:o?{content:o,refusal:null}:null}],usage:W0(s,r),timings:Q0(s)}}function DM(t){if(!t||typeof t!="object")throw new TypeError("The request must be an object.");let e=t;if(typeof e.model!="string"||!e.model)throw new TypeError("model is required.");let n=e.model,i=ri(n);if(!i)throw new Je("model-not-supported",`${n} isn't a model webgllm runs (see models.list()).`);if(typeof e.prompt!="string")throw new TypeError("prompt must be a string.");if(!e.prompt)throw new TypeError("prompt must not be empty.");for(let l of["n","best_of"]){let f=Ye(e,l,{min:1,integer:!0});if(f!==void 0&&f>1)throw dt(`${l} > 1 isn't supported: one choice per request.`)}if(e.suffix!==void 0&&e.suffix!==null)throw dt("suffix isn't supported.");if(e.logprobs!==void 0&&e.logprobs!==null&&typeof e.logprobs!="boolean")throw new TypeError("logprobs must be a boolean.");let s=e.logprobs===!0,r=Ye(e,"top_logprobs",{min:0,max:20,integer:!0});if(r!==void 0&&!s)throw new TypeError("top_logprobs needs logprobs: true.");let o=U0(e.logit_bias),a=Ye(e,"max_tokens",{min:0,integer:!0}),u=Ye(e,"seed",{integer:!0}),c=typeof e.stop=="string"?[e.stop]:e.stop;if(c!=null&&(!Array.isArray(c)||c.some(l=>typeof l!="string")))throw new TypeError("stop must be a string or an array of strings.");let h=(c??[]).filter(Boolean);if(e.echo!==void 0&&e.echo!==null&&typeof e.echo!="boolean")throw new TypeError("echo must be a boolean.");if(e.cache_prompt!==void 0&&e.cache_prompt!==null&&typeof e.cache_prompt!="boolean")throw new TypeError("cache_prompt must be a boolean.");return{model:n,stream:e.stream===!0,includeUsage:e.stream_options?.include_usage===!0,logprobs:s,echo:e.echo===!0?e.prompt:void 0,generate:{chat:[],tools:[],prompt:e.prompt,sampling:j0(e,i,void 0),...a!==void 0&&{maxTokens:a},...h.length&&{stop:h},...u!==void 0&&{seed:u},...e.cache_prompt===!1&&{cachePrompt:!1},...s&&{logprobs:s,...r!==void 0&&{topLogprobs:r}},...o&&{logitBias:o}}}}function IM(t,e,n,i,s){return{id:t.id,object:"text_completion",created:t.created,model:t.model,choices:[{index:0,text:e,finish_reason:n,logprobs:i?{content:i,refusal:null}:null}],...s&&{usage:W0(s),timings:Q0(s)}}}var x$=new TextEncoder,v$=new TextDecoder,df=t=>x$.encode(t);function y$(t,e){let n=Math.min(t.length,e.length);for(let i=0;i<n;i++)if(t[i]!==e[i])return t[i]-e[i];return t.length-e.length}var V0=new WeakMap;function ow(t){let e=V0.get(t);if(e)return e;let n=t.vocabSize,i=new Array(n),s=[],r=[];for(let a=0;a<n;a++){let u=t.isSpecial(a)?new Uint8Array(0):t.tokenBytes(a);i[a]=u,u.length&&(s.push(a),u.every(c=>c===32||c===10||c===9||c===13)&&r.push(a))}s.sort((a,u)=>y$(i[a],i[u]));let o={size:n,bytes:i,order:Int32Array.from(s),whitespace:Int32Array.from(r)};return V0.set(t,o),o}var X0=new WeakMap;function b$(t,e){let n=[...new Set(e)].filter(o=>t.bytes[o]?.length).sort((o,a)=>o-a);if(!n.length)return t;let i=X0.get(t);i||X0.set(t,i=new Map);let s=n.join(","),r=i.get(s);if(!r){let o=t.bytes.slice();for(let u of n)o[u]=new Uint8Array(0);let a=u=>!n.includes(u);r={size:t.size,bytes:o,order:t.order.filter(a),whitespace:t.whitespace.filter(a)},i.set(s,r)}return r}var De=(t,e)=>({k:"pick",options:[{s:df(t),next:e}],i:0}),Vi=t=>({k:"pick",options:t.map(e=>({s:df(e.text),next:e.next})),i:0}),zn=t=>({k:"fn",on:t}),We=t=>{let e=t.flatMap(n=>n.k==="alt"?n.options:[n]);return e.length===1?e[0]:{k:"alt",options:e}},k$=new Set(["pick","until","quoted","fn","pre"]),xn=t=>k$.has(t.k)||t.k==="alt"&&t.options.some(xn),uf=t=>t.k==="special"?t.ids:t.k==="alt"?t.options.flatMap(uf):t.k==="pre"&&t.nodes.includes(Kn)?uf(t.end()):[];function cf(t,e){if(t.k==="special")return t.ids.includes(e)?t.next(e):null;if(t.k==="pre")return t.nodes.includes(Kn)?cf(t.end(),e):null;if(t.k==="alt")for(let n of t.options){let i=cf(n,e);if(i)return i}return null}var _$=t=>t>=48&&t<=57||t>=65&&t<=70||t>=97&&t<=102,$$=new Set([92,47,98,102,110,114,116]);function sr(t,e){switch(t.k){case"pick":{let n;for(let i of t.options)if(i.s[t.i]===e){if(t.i+1===i.s.length)return i.next();(n??=[]).push(i)}return n?{k:"pick",options:n,i:t.i+1}:null}case"until":{if(t.suffix[t.m]===e)return t.m+1===t.suffix.length?t.next():{...t,m:t.m+1};for(let n=t.m;n>0;n--){let i=t.suffix[n-1]===e;for(let s=0;i&&s<n-1;s++)i=t.suffix[s]===t.suffix[t.m-n+1+s];if(i)return{...t,m:n}}return t.m===0?t:{...t,m:0}}case"quoted":return t.q===0?e===34||e===39?{...t,q:e}:null:t.esc===1?e===t.q||$$.has(e)?{...t,esc:0}:e===117?{...t,esc:2}:null:t.esc>1?_$(e)?{...t,esc:t.esc===5?0:t.esc+1}:null:e===92?{...t,esc:1}:e===t.q?t.next():t;case"fn":return t.on(e);case"pre":{let n=[];for(let i of t.nodes)mf(i,e,n);return n.length?n.length===1&&n[0]===Kn?t.end():{k:"pre",nodes:n.sort((i,s)=>i-s),end:t.end}:null}case"alt":{let n=[];for(let i of t.options){let s=xn(i)?sr(i,e):null;s&&n.push(s)}return n.length?We(n):null}default:return null}}function pi(t,e){let n=t;for(let i=0;i<e.length&&n;i++){if(!xn(n))return null;n=sr(n,e[i])}return n}function S$(t,e){let n=t;for(let i=0;i<e.length&&n;i++){if(!xn(n))return n.k==="json"&&i>0?{json:n,at:i}:null;n=sr(n,e[i])}return null}var Y0=t=>t===32||t===10||t===9||t===13,yt=(t,e)=>{t[e>>>5]|=1<<(e&31)};function af(t,e,n,i=t.order,s){let{bytes:r}=t,o=(a,u,c,h)=>{let l=a;for(;l<u&&r[i[l]].length===c;)c>0&&yt(n,i[l]),l++;if(h.k==="json"&&s)for(;l<u;l++)s(h,r[i[l]].subarray(c),i[l])&&yt(n,i[l]);if(xn(h))for(;l<u;){let f=r[i[l]][c],p=l+1,d=u;for(;p<d;){let g=p+d>>>1;r[i[g]][c]>f?d=g:p=g+1}let m=sr(h,f);m&&o(l,p,c+1,m),l=p}};o(0,i.length,0,e)}var J0=new WeakMap;function A$(t,e){let n=J0.get(t);n||J0.set(t,n=new Map);let i=e.join(","),s=n.get(i);if(!s){let r=new Uint32Array(Math.ceil(t.size/32)),o=[];for(let a of t.order)t.bytes[a].some(u=>e.includes(u))?o.push(a):yt(r,a);s={safe:r,rest:Int32Array.from(o)},n.set(i,s)}return s}var Pa={depth:0,str:!1,esc:!1};function qa(t,e){let{depth:n,str:i,esc:s}=t;for(let r of e)i?s?s=!1:r===92?s=!0:r===34&&(i=!1):r===34?i=!0:r===123||r===91?n++:(r===125||r===93)&&n--;return{depth:n,str:i,esc:s}}var Z0=new WeakMap,Da=t=>String.fromCharCode(...t);function lf(t){let e=Z0.get(t);if(!e){let n=new Map;for(let i of t.order){let s=Da(t.bytes[i]);n.has(s)||n.set(s,i)}Z0.set(t,e={ids:n,byByte:new Map})}return e}function E$(t,e){let n=lf(t),i=n.byByte.get(e);if(!i){let s=[];for(let r of t.order){let o=t.bytes[r];for(let a=1;a<o.length;a++)o[a]===e&&s.push(r,a)}n.byByte.set(e,i=Int32Array.from(s))}return i}var T$=16;function ew(t,e,n,i,s,r,o){let a=T$,u=(h,l,f)=>{for(let p=e.length;p>f;p--){let d=t.get(Da(e.subarray(f,p)));if(d===void 0||!et(l,d))continue;if(a--<=0)return"no";let m=`${h}${d},`,g=s.get(m);try{if(g===void 0&&(g=(h===r?n:s.get(h)).clone(),s.set(m,g),g.accept(d)),g==="no")return"no";if(p===e.length)return!o||g.complete?[d]:"no";let w=u(m,g.computeMask(),p);if(w)return w==="no"?w:[d,...w]}catch(w){if(!(w instanceof Ze))throw w;return g&&g!=="no"&&g.dispose(),s.set(m,"no"),"no"}}return null},c=u(r,i,0);return Array.isArray(c)?c:null}function tw(t,e){let n=new Uint8Array(256);for(let i=0;i<e.length;i++)for(let s=e[i];s!==0;s&=s-1){let r=i*32+(31-Math.clz32(s&-s));t.bytes[r]?.length&&(n[t.bytes[r][0]]=1)}return n}var nw=new WeakMap;function Na(t){let e=nw.get(t);return e===void 0&&nw.set(t,e=JSON.stringify(t)),e}var M$=(t,e)=>$a(_0(t,e));function aw(t,e){let n=(i,s)=>{let r=(c,h)=>{let l=()=>n(i,[...s,c]);return ci(i,h)?{k:"until",suffix:df(`
</parameter>
`),m:0,next:l}:{k:"json",schema:M$(i,h),next:()=>De(`
</parameter>
`,l)}},o=([c,h])=>({text:ci(i,h)?`<parameter=${c}>`:`<parameter=${c}>
`,next:()=>r(c,h)}),a=i.properties.filter(([c])=>i.required.includes(c)),u=a.filter(([c])=>!s.includes(c));return u.length?Vi((a.length>F$?u.slice(0,1):u).map(o)):Vi([{text:`</function>
`,next:()=>({k:"special",ids:[e.end],next:()=>R$(t,e)})},...i.properties.filter(([c])=>!i.required.includes(c)).map(o)])};return Vi(t.map(i=>({text:`
<function=${i.name}>
`,next:()=>n(i,[])})))}var F$=6,R$=(t,e)=>Ue(()=>({k:"special",ids:[...e.eog,...e.parallel?[e.start]:[]],next:n=>n===e.start?aw(t,e):{k:"end"}})),hf=(t,e)=>t>=20?e():We([e(),zn(n=>n===32||n===9?hf(t+1,e):null)]),Ue=t=>We([t(),De(" ",t),De(`
`,()=>We([De(`
`,()=>hf(0,t)),hf(0,t)]))]),ff=t=>t>=48&&t<=57,Oa=(t,e)=>{let n=()=>We([e(),zn(i=>ff(i)?n():null)]);return t?zn(i=>ff(i)?n():null):n()},C$=t=>{let e=()=>We([t(),zn(s=>s===101||s===69?We([zn(r=>r===43||r===45?Oa(!0,t):null),Oa(!0,t)]):null)]),n=()=>We([De(".",()=>Oa(!0,e)),e()]),i=zn(s=>s===48?n():s>=49&&s<=57?Oa(!1,n):null);return We([De("-",()=>i),i])},pf=t=>({k:"quoted",q:0,esc:0,next:t});function Ia(t){let e=s=>()=>Ue(()=>De(s,()=>Ue(t))),n=s=>pf(()=>Ue(()=>De(":",()=>Ue(()=>Ia(()=>We([s(),Ue(()=>De(",",()=>Ue(()=>n(s))))])))))),i=s=>Ia(()=>We([s(),De(",",()=>Ue(()=>i(s)))]));return We([De("{",()=>Ue(()=>We([De("}",()=>Ue(t)),n(e("}"))]))),De("[",()=>Ue(()=>We([De("]",()=>Ue(t)),i(e("]"))]))),pf(t),C$(t),Vi(["True","False","None","true","false","null"].map(s=>({text:s,next:t})))])}var uw=t=>t>=65&&t<=90||t>=97&&t<=122||t===95,P$=t=>uw(t)||ff(t)||t===46,iw=t=>{let e=()=>We([t(),zn(n=>P$(n)?e():null)]);return zn(n=>uw(n)?e():null)};function q$(t){return{k:"pre",nodes:Rt(ir,[]).sort((e,n)=>e-n),end:t}}var cw=23,ir=0,en=cw,Ct=2*cw,Kn=Ct+257*4,Ba=256,nr=(t,e)=>Ct+t*4+e;function Rt(t,e){if(e.includes(t))return e;if(t===Kn)return e.push(t),e;if(t>=Ct){let r=t-Ct>>2,o=t-Ct&3;return o===0&&r>=Ba?Rt(en,e):(e.push(t),o===0?Rt(en,e):e)}let n=t<en?ir:en,i=t-n,s=n===ir?nr(0,0):Kn;return i>=22?Rt(s,e):(e.push(t),Rt(i===1?n+2:s,e))}function mf(t,e,n){if(t===Kn)return;if(t>=Ct){let r=t-Ct>>2,o=t-Ct&3;if(o>0){e>=128&&e<192&&Rt(nr(r,o-1),n);return}if(e===10||e===60)return;let a=e<128?0:e>=192&&e<224?1:e>=224&&e<240?2:e>=240&&e<248?3:-1;a>=0&&Rt(nr(r+1,a),n);return}let i=t<en?ir:en,s=t-i;s===0?e===32?Rt(i===ir?nr(0,0):Kn,n):e===10&&Rt(i+1,n):s===1?e===10&&Rt(i+2,n):(e===32||e===9)&&Rt(t+1,n)}function N$(t,e,n=0){let i=t;for(let s=n;s<e.length&&i.length;s++){let r=[];for(let o of i)mf(o,e[s],r);i=r}return i}var Qi=32767;function lw(t,e,n){let i=t.length,s=e;for(;n>0;n--,s++){if(s>=i)return 0;if(t[s]<128||t[s]>=192)return Qi}let r=0;for(;s<i;){let o=t[s];if(o===10){let u=s+1;t[u]===10&&u++;let c=u;for(;u<i&&(t[u]===32||t[u]===9);)u++;return u===i&&u-c<=20?r:Qi}let a=o===60?-1:o<128?0:o>=192&&o<224?1:o>=224&&o<240?2:o>=240&&o<248?3:-1;if(a<0)return Qi;r++,s++;for(let u=a;u>0;u--,s++){if(s>=i)return r;if(t[s]<128||t[s]>=192)return Qi}}return r>0&&t[i-1]===32?r-1:r}var sw=new WeakMap;function hw(t){let e=sw.get(t);return e||sw.set(t,e={need:[],bits:new Map}),e}function rw(t,e){let n=hw(t),i=n.need[e];if(!i){i=new Int16Array(t.size).fill(Qi);for(let s of t.order)i[s]=Math.min(lw(t.bytes[s],0,e),Qi);n.need[e]=i}return i}function O$(t,e){let n=Math.ceil(t.size/32);if(e>=Ct&&e<Kn){let r=e-Ct>>2,o=rw(t,e-Ct&3),a=Ba-r,u=new Uint32Array(n);for(let c of t.order)o[c]<=a&&yt(u,c);return u}let i=hw(t),s=i.bits.get(e);if(s)return s;if(s=new Uint32Array(n),e>=en&&e<Ct)for(let r of t.whitespace)N$([e],t.bytes[r]).length&&yt(s,r);else if(e<en){let r=rw(t,0),o=nr(0,0);for(let a of t.order){if(r[a]<=Ba){yt(s,a);continue}let u=t.bytes[a],c=Rt(e,[]).filter(h=>h<en);for(let h=0;h<u.length&&c.length;h++){let l=[];for(let f of c)mf(f,u[h],l);if(l.includes(o)&&lw(u,h+1,0)<=Ba){yt(s,a);break}c=l.filter(f=>f<en)}}}return i.bits.set(e,s),s}function B$(t,e,n){for(let i of e.nodes){let s=O$(t,i);for(let r=0;r<n.length;r++)n[r]|=s[r]}}function D$(t,e,n,i){let s=()=>({k:"special",ids:[e],next:()=>({k:"end"})}),r=()=>Ue(()=>De("]",s)),o=()=>n?We([De(",",()=>Ue(u)),r()]):r(),a=()=>Ue(()=>De(")",o)),u=()=>{let c=t.map(l=>{let f=()=>Vi(l.properties.map(([p,d])=>({text:`${p}=`,next:()=>(Aa(l,d)?pf:Ia)(()=>We([a(),De(",",()=>Ue(f))]))})));return{text:`${l.name}(`,next:()=>Ue(l.properties.length?f:()=>De(")",o))}}),h=c.length?[Vi(c)]:[];if(i){let l=()=>iw(()=>De("=",()=>Ia(()=>We([a(),De(",",()=>Ue(l))]))));h.push(iw(()=>De("(",()=>Ue(()=>We([De(")",o),l()])))))}return We(h)};return De("[",()=>Ue(u))}var La=class{o;state=null;thinking;sub;after;scanned=Pa;ends=new Map;starts;copies=new Map;fresh=new Map;afters=new WeakMap;opens=new Map;openCopies=new Map;prepared;tools;opaque;vocab;notInValue;started=!1;constructor(e){this.o=e,this.thinking=fa({startsInThinking:e.startsInThinking,format:e.format}),this.tools=e.tools.map(hi);let n=e.required&&e.thinks?[e.think,e.thinkEnd].filter(i=>i!==null):[];this.opaque=e.format==="lfm2"?[]:[e.start,e.end,...n],this.vocab=b$(e.vocab,this.opaque),this.notInValue=[...e.eog,...this.opaque],e.startsInThinking||(this.pre=this.freshPreamble())}get calling(){return this.state!==null&&this.state.k!=="end"&&!this.closed}get holding(){return this.active!==null}closed=!1;pre=null;get active(){return this.state!==null?this.state:this.pre!==null&&!this.thinking.thinking?this.pre:null}freshPreamble(){return!this.o.required||this.o.format==="lfm2"?null:q$(()=>({k:"special",ids:[this.o.start],next:()=>this.begin()}))}begin(){return this.o.format==="lfm2"?D$(this.tools,this.o.end,this.o.parallel,!this.o.restricted):aw(this.tools,{end:this.o.end,eog:this.o.eog,start:this.o.start,parallel:this.o.parallel})}async ready(){let e=this.active;if(e?.k==="json"&&!this.sub)this.sub=(await this.freshFor(e.schema,!1)).constraint.clone(),this.after=this.afterOf(e),this.scanned=Pa,this.forget();else if(e&&xn(e)&&this.prepared?.state!==e){let n=new Uint32Array(Math.ceil(this.vocab.size/32)),i=[],s=new Map;this.walk(e,n,(r,o,a)=>(s.set(Na(r.schema),r.schema),i.push({json:r,rest:o,token:a}),!1));for(let r of s.values())await this.freshFor(r,!0);for(let{json:r,rest:o,token:a}of i)this.openWith(r,o)&&yt(n,a);this.prepared={state:e,bits:n}}}walk(e,n,i){if(e.k==="pre")return B$(this.vocab,e,n);if(e.k==="until"?e.m===0:e.k==="quoted"&&e.q!==0&&!e.esc){let{safe:r,rest:o}=A$(this.vocab,e.k==="until"?[e.suffix[0]]:[e.q,92]);n.set(r),af(this.vocab,e,n,o,i)}else af(this.vocab,e,n,void 0,i)}async freshFor(e,n){let i=Na(e),s=this.fresh.get(i);if(s?.constraint)return s;if(s?.failed&&n)return;let r;try{r=await this.o.json(e)}catch(o){if(!n)throw o;this.fresh.has(i)||this.fresh.set(i,{n:this.fresh.size,failed:!0});return}return s=this.fresh.get(i),s?.constraint?r.dispose():s?s.constraint=r:this.fresh.set(i,s={n:this.fresh.size,constraint:r}),s}afterOf(e){let n=this.afters.get(e);return n||this.afters.set(e,n=e.next()),n}openWith(e,n){let i=this.fresh.get(Na(e.schema));if(!i?.constraint)return null;let s=i.constraint.computeMask();if(i.starts??=tw(this.vocab,s),!i.starts[n[0]])return null;let r=this.opened(i,s,n,!1);if(r)return{tokens:r,end:n.length};let o=this.afterOf(e);if(!xn(o))return null;for(let a=1;a<n.length;a++){if(!pi(o,n.subarray(a)))continue;let u=n.subarray(0,a),c=qa(Pa,u);if(Y0(u[a-1])||c.depth!==0||c.str)continue;let h=this.opened(i,s,u,!0);if(h)return{tokens:h,end:a}}return null}opened(e,n,i,s){let r=`${e.n}${s?"!":":"}${Da(i)}`,o=this.opens.get(r);return o===void 0&&(o=ew(lf(this.vocab).ids,i,e.constraint,n,this.openCopies,`${e.n}:`,s),this.opens.set(r,o)),o}mask(){let e=this.active;if(e===null)return null;let n=new Uint32Array(Math.ceil(this.vocab.size/32));switch(e.k){case"end":for(let i of this.o.eog)yt(n,i);return n;case"special":for(let i of e.ids)yt(n,i);return n;case"json":{if(!this.sub)throw new Error("ToolCallGrammar.ready() must run before mask().");let i=this.sub.computeMask();n.set(i.subarray(0,n.length));for(let o of this.notInValue)n[o>>>5]&=~(1<<(o&31));this.sub.complete&&af(this.vocab,this.after,n);let s=this.after;if(!xn(s))return n;let{bytes:r}=this.vocab;for(let o=0;o<256;o++){if(!sr(s,o))continue;let a=E$(this.vocab,o);for(let u=0;u<a.length;u+=2){let c=a[u],h=a[u+1];(n[c>>>5]&1<<(c&31))===0&&pi(s,r[c].subarray(h))&&this.endsValue(i,r[c].subarray(0,h))&&yt(n,c)}}return n}default:this.prepared?.state===e?n.set(this.prepared.bits):this.walk(e,n,this.into);for(let i of uf(e))yt(n,i);return e===this.pre&&this.o.opensThinking&&!this.started&&this.o.think!==null&&yt(n,this.o.think),n}}textOf(e){return e===this.o.think?"<think>":e===this.o.thinkEnd?"</think>":v$.decode(this.o.vocab.bytes[e]??new Uint8Array(0))}observe(e,n){this.started=!0;let i=this.state;if(i===null){let h=this.thinking.thinking;if((!h||this.o.format!=="lfm2")&&e===this.o.start)this.state=this.begin(),this.pre=null;else if(!h&&this.pre){let p=this.vocab.bytes[e]??new Uint8Array(0);p.length&&(this.pre=pi(this.pre,p))}let l=e===this.o.think?"<think>":e===this.o.thinkEnd?"</think>":e===this.o.start&&this.o.format!=="lfm2"?"<tool_call>":void 0,f=n??l??this.textOf(e);this.thinking.observe(f,void 0,l),h&&!this.thinking.thinking&&this.state===null&&(this.pre=this.freshPreamble());return}if(i.k==="end")return;if(e===this.o.end?this.closed=!0:e===this.o.start&&(this.closed=!1),i.k==="special"){if(!i.ids.includes(e))throw new Error("The tool call's grammar didn't allow that token.");this.state=i.next(e);return}let s=this.vocab.bytes[e]??new Uint8Array(0);if(i.k==="json"){let h=this.sub,l=h.complete&&s.length?pi(this.after,s):null;if(!l){if(!this.notInValue.includes(e)&&et(h.computeMask(),e)){h.accept(e),this.scanned=qa(this.scanned,s),this.forget();return}let f=this.straddle(h.computeMask(),e);if(!f)throw new Error("The tool call's grammar didn't allow that token.");for(let p of f.heads)h.accept(p);l=f.out}h.dispose(),this.sub=this.after=void 0,this.forget(),this.state=l;return}let r=s.length?pi(i,s):cf(i,e);if(r){this.state=r;return}let o=s.length?S$(i,s):null,a=o&&s.subarray(o.at),u=o&&this.openWith(o.json,a);if(!o||!u)throw new Error("The tool call's grammar didn't allow that token.");if(u.end<a.length){this.state=pi(this.afterOf(o.json),a.subarray(u.end));return}let c=this.fresh.get(Na(o.json.schema)).constraint.clone();for(let h of u.tokens)c.accept(h);this.sub?.dispose(),this.sub=c,this.after=this.afterOf(o.json),this.state=o.json,this.scanned=qa(Pa,a),this.forget()}into=(e,n)=>this.openWith(e,n)!==null;endsValue(e,n){if(Y0(n[n.length-1]))return null;let i=qa(this.scanned,n);if(i.depth!==0||i.str||(this.starts??=tw(this.vocab,e),!this.starts[n[0]]))return null;let s=Da(n),r=this.ends.get(s);return r===void 0&&(r=ew(lf(this.vocab).ids,n,this.sub,e,this.copies,"",!0),this.ends.set(s,r)),r}forget(){this.ends.clear(),this.starts=void 0;for(let e of this.copies.values())e!=="no"&&e.dispose();this.copies.clear()}straddle(e,n){let i=this.after;if(!xn(i))return null;let s=this.vocab.bytes[n]??new Uint8Array(0);for(let r=1;r<s.length;r++){let o=pi(i,s.subarray(r));if(!o)continue;let a=this.endsValue(e,s.subarray(0,r));if(a)return{heads:a,out:o}}return null}dispose(){this.forget(),this.sub?.dispose(),this.sub=void 0;for(let{constraint:e}of this.fresh.values())e?.dispose();this.fresh.clear();for(let e of this.openCopies.values())e!=="no"&&e.dispose();this.openCopies.clear(),this.opens.clear()}};var gf=class{limit;think;thinkEnd;bytesOf;otherEnds;closersOf;state="idle";remaining;at=0;forcing=[];forced;tokens=0;prefilled=0;exhausted=!1;text="";decoder=new TextDecoder;constructor(e,n,i,s,r=[],o=[],a){this.limit=e,this.think=n,this.thinkEnd=i,this.bytesOf=s,this.otherEnds=o,this.closersOf=a,this.remaining=e,this.forced=[...r,i],this.forcing=this.forced}ends(e){return e===this.thinkEnd||this.otherEnds.includes(e)}get ended(){return this.state==="done"}get forcedToken(){return this.state==="forcing"&&this.at<this.forcing.length?this.forcing[this.at]:null}prefill(e){for(let n of e){if(this.state==="forcing"&&!this.ends(n)&&(this.closersOf||n!==this.forcing[this.at])){this.closersOf&&(this.text+=this.decoder.decode(this.bytesOf(n),{stream:!0}));continue}this.accept(n)}this.closersOf&&this.state==="forcing"&&(this.forcing=[...this.closersOf(this.text),...this.forced]),(this.state==="counting"||this.state==="waiting")&&(this.prefilled=this.limit-this.remaining)}observe(e,n,i){switch(this.spent&&(this.exhausted=!0),this.state){case"idle":if(n.answering&&(this.state="done"),!n.thinking)return;this.state="counting",this.count(e,n,i);return;case"done":return;case"counting":case"waiting":if(!n.thinking){this.tokens=n.tokens,this.state="done";return}this.count(e,n,i);return;case"forcing":this.at++,(!n.thinking||this.at>=this.forcing.length)&&(this.state="done")}}count(e,n,i){if(this.closersOf&&(this.text+=this.decoder.decode(this.bytesOf(e),{stream:!0})),this.tokens=n.tokens-n.held,this.remaining=this.limit-this.prefilled-this.tokens,n.closing>0){this.remaining-n.held<=0&&(this.state="forcing",this.forcing=i(n.closing),this.at=0);return}this.remaining>0||(this.tokens===0||fw(this.bytesOf(e))?this.force():this.state="waiting")}startCounting(){this.text="",this.state="counting",this.remaining=this.limit,this.remaining<=0&&this.force()}force(){this.state="forcing",this.forcing=this.closersOf?[...this.closersOf(this.text),...this.forced]:this.forced,this.at=0}get spent(){return this.state==="forcing"||this.state==="waiting"}accept(e){switch(this.state){case"idle":e===this.think&&this.startCounting();return;case"done":return;case"counting":case"waiting":{if(this.ends(e)){this.state="done";return}this.closersOf&&(this.text+=this.decoder.decode(this.bytesOf(e),{stream:!0}));let n=fw(this.bytesOf(e));this.state==="waiting"?n&&this.force():--this.remaining<=0&&(n?this.force():this.state="waiting");return}case"forcing":this.at++,(this.ends(e)||this.at>=this.forcing.length)&&(this.state="done")}}get stats(){return{thinkingTokens:this.tokens,thinkingBudgetTokens:this.limit,thinkingBudgetExhausted:this.exhausted||this.spent}}};function fw(t){if(t.length===0)return!0;for(let e=1;e<=Math.min(4,t.length);e++){let n=t[t.length-e];if((n&192)!==128){let i=n>=240?4:n>=224?3:n>=192?2:1;return e>=i}}return!1}function dw(t,e,n,i,s=[],r=[],o){if(t===void 0)return null;if(!Number.isSafeInteger(t)||t<0)throw new Error("thinkingBudgetTokens must be a nonnegative safe integer.");let{think:a,thinkEnd:u}=e;if(a===null||u===null||a===u||!Number.isSafeInteger(a)||!Number.isSafeInteger(u)||a<0||u<0)throw new Error("A thinking budget requires distinct single-token <think> and </think> markers.");let c=new gf(t,a,u,i,s,r,o);return c.prefill(n()),c}function mw(t,e,n){let i=!!n.continueFinalMessage,s={...n,addGenerationPrompt:!1,continueFinalMessage:!1},r=t.applyChatTemplate(i?e.slice(0,-1):e,s),o=t.applyChatTemplate(e,i?n:{...n,addGenerationPrompt:!0}),a=0;for(;a<r.length&&a<o.length&&r[a]===o[a];)a++;let u=o.slice(a),c=t.encode(u,{addSpecialTokens:!1});return c.length&&/^\s/.test(t.decode([c[0]]))&&!/^\s/.test(u)&&c.shift(),c}function gw(t){let e=0,n=t.replace(/\r\n?/g,`
`).split(`
`);for(let o of n.slice(0,-1))e=pw(o,e);let i=n[n.length-1],s=pw(i,e);if(s>0)return`
`+"`".repeat(s);if(e>0)return"";let r=0;for(let[o]of i.matchAll(/`+/g))r=r===0?o.length:r===o.length?0:r;return r===0?"":(i.endsWith("`")?" ":"")+"`".repeat(r)}function pw(t,e){let n=/^ {0,3}(`{3,})(.*)$/.exec(t);return e>0?n&&n[1].length>=e&&n[2].trim()===""?0:e:n&&!n[2].includes("`")?n[1].length:0}function ww(t,e){if(e===void 0)return t;if(!Number.isSafeInteger(e)||e<0)throw new RangeError("maxTokens must be a nonnegative safe integer.");return Math.min(e,t)}var za=class{constraint;thinkEnd;reasoning;thinkingMask;ends;tags;constructor(e,n,i,s,r,o=[]){this.constraint=e,this.thinkEnd=i,this.reasoning=s,this.ends=[...n].filter(a=>a>=0&&a<r),this.tags=[...o].filter(a=>a>=0&&a<r),this.thinkingMask=new Uint32Array(Math.ceil(r/32)).fill(4294967295);for(let a of this.ends)this.thinkingMask[a>>>5]&=~(1<<(a&31))}get answering(){return!this.reasoning}get complete(){return!this.reasoning&&this.constraint.complete}withEnds(e){let n=et(e,this.constraint.eosTokenId);if(!n&&!this.tags.some(s=>et(e,s)))return e;if(this.ended?.from===e)return this.ended.mask;let i=this.withEndsOf(e,n);return this.ended={from:e,mask:i},i}ended;mask(e){if(!this.reasoning)return this.withEnds(this.constraint.computeMask());if(!e?.length)return this.thinkingMask;let n=this.refusing.get(e);if(!n){n=this.thinkingMask.slice();for(let i of e)n[i>>>5]&=~(1<<(i&31));this.refusing.set(e,n)}return n}refusing=new Map;observe(e,n=!1){this.reasoning?(e===this.thinkEnd||n)&&(this.reasoning=!1):this.constraint.accept(this.ends.includes(e)?this.constraint.eosTokenId:e)}previewAnswerDrafts(e){if(this.reasoning)throw new Error("Answer drafts require the structured-answer phase.");let n=this.constraint.clone(),i=[],s=[];try{let r=()=>{let o=n.computeMask();return this.withEndsOf(o,et(o,n.eosTokenId))};s.push(r());for(let o of e){if(o===n.eosTokenId||this.ends.includes(o)||!et(s[s.length-1],o))break;n.accept(o),i.push(o),s.push(r())}return{drafts:i,masks:s}}finally{n.dispose()}}withEndsOf(e,n){let i=e.slice();if(n)for(let s of this.ends)s>>>5<i.length&&(i[s>>>5]|=1<<(s&31));for(let s of this.tags)s>>>5<i.length&&(i[s>>>5]&=~(1<<(s&31)));return i}dispose(){this.constraint.dispose()}};function xw(t,e){for(let n=0;n<t.length;n++)((e[n>>>5]??0)&1<<(n&31))===0&&(t[n]=-1/0)}function vw(t){try{t.engine.reset()}finally{t.cached.length=0}}async function yw(t,e,n){if(e!==!1)return n();vw(t);try{return await n()}finally{vw(t)}}var Ka=class{free;limit;entries=[];constructor(e,n=134217728){this.free=e,this.limit=n}get bytes(){return this.entries.reduce((e,n)=>e+n.bytes,0)}get size(){return this.entries.length}get budget(){return this.limit}setBudget(e){if(!Number.isFinite(e)||e<0)throw new RangeError("promptCacheBytes must be a nonnegative number.");this.limit=e,this.evict(0)}match(e,n=e.length){let i;for(let s of this.entries){let r=s.keys.length;r>n||r>e.length||i&&r<=i.keys.length||wf(e,s.keys)&&(i=s)}return i&&this.touch(i),i}has(e){let n=this.entries.find(i=>i.keys.length===e.length&&wf(e,i.keys));return n&&this.touch(n),!!n}makeRoom(e){return this.fits(e)?(this.evict(e),!0):!1}holds(e){return this.entries.some(n=>n.state===e)}fits(e){return e>0&&e<=this.limit}add(e,n,i){if(!this.fits(n))return this.free(i),!1;let s=this.entries.findIndex(r=>r.keys.length===e.length&&wf(e,r.keys));return s>=0&&this.free(this.entries.splice(s,1)[0].state),this.evict(n),this.entries.push({keys:e.slice(),bytes:n,state:i}),!0}clear(){let e=this.entries;this.entries=[];for(let n of e)this.free(n.state)}evict(e){let n=this.bytes;for(;this.entries.length&&n+e>this.limit;){let i=this.entries.shift();n-=i.bytes,this.free(i.state)}}touch(e){let n=this.entries.indexOf(e);n>=0&&n<this.entries.length-1&&(this.entries.splice(n,1),this.entries.push(e))}};function wf(t,e){if(e.length>t.length)return!1;for(let n=0;n<e.length;n++)if(t[n]!==e[n])return!1;return!0}function bw(t,e,n,i,s,r,o={}){if(r===void 0||r<=0||r>n||t.snapshotPosition("prefix")!==r||s.some(h=>h.start<r))return;let a=i.slice(0,r);if(e.has(a))return;let u=t.savedPrefixBytes(r);if(!e.makeRoom(u))return;let c;try{c=t.savePrefix(r)}catch(h){if(o.lost?.())throw h;o.log?.(`Couldn't save a prompt prefix: ${h instanceof Error?h.message:String(h)}`);return}if(c&&e.add(a,u,c))return{keys:a,saved:c}}var I$=512*2**20,$w="webgl-prompt-cache",kw=843859799,di=16,Sw=".prefix";function Aw(t){let e,n=()=>e??=navigator.storage.getDirectory().then(i=>i.getDirectoryHandle($w,{create:!0})).then(i=>i.getDirectoryHandle(Di(t),{create:!0}));return{async names(){let i=[],s=await n();for await(let r of s.keys())i.push(r);return i},async read(i,s=0,r){let o=await(await(await n()).getFileHandle(i)).getFile();return{size:o.size,bytes:await o.slice(s,r).arrayBuffer()}},async write(i,s){let o=await(await(await n()).getFileHandle(i,{create:!0})).createSyncAccessHandle();try{o.truncate(0);let a=0;for(let u of s)a+=o.write(u,{at:a});o.flush()}finally{o.close()}},async writeAt(i,s,r){let a=await(await(await n()).getFileHandle(i)).createSyncAccessHandle();try{a.write(r,{at:s}),a.flush()}finally{a.close()}},async remove(i){await(await n()).removeEntry(i).catch(()=>{})}}}function Ew(t,e){return e?e.aborted?(t.catch(()=>{}),Promise.resolve(void 0)):new Promise((n,i)=>{let s=()=>n(void 0);e.addEventListener("abort",s,{once:!0}),t.then(r=>{e.removeEventListener("abort",s),n(r)},r=>{e.removeEventListener("abort",s),i(r)})}):t}function xf(t,e){let n=2166136261,i=16777619;for(let r=0;r<t.length;r++)n=Math.imul(n^t[r],16777619),i=Math.imul(i^t[r],1540483477)^i>>>15;let s=2166136261;for(let r=0;r<e.length;r++)s=Math.imul(s^e.charCodeAt(r),16777619);return`${t.length}-${(n>>>0).toString(16)}${(i>>>0).toString(16)}-${(s>>>0).toString(16)}${Sw}`}function _w(t){let e=new Uint8Array(8);return new DataView(e.buffer).setFloat64(0,t,!0),e}function vf(t,e){if(e.length>t.length)return!1;for(let n=0;n<e.length;n++)if(t[n]!==e[n])return!1;return!0}var Ga=class{folder;identity;limit;index;clock=0;stamp(){return this.clock=Math.max(Date.now(),this.clock+1)}constructor(e,n,i=I$){this.folder=e,this.identity=n,this.limit=i}get budget(){return this.limit}async setBudget(e){if(!Number.isFinite(e)||e<0)throw new RangeError("promptCacheDiskBytes must be a nonnegative number.");e!==this.limit&&(this.limit=e,await this.evict(0))}entries(){return this.index??=(async()=>{let e=new Map;for(let n of await this.folder.names())if(n.endsWith(Sw))try{let i=await this.readHeader(n);i?(e.set(n,i.entry),this.clock=Math.max(this.clock,i.entry.used)):await this.folder.remove(n)}catch{await this.folder.remove(n)}return e})()}async readHeader(e){let n=await this.folder.read(e,0,di);if(n.bytes.byteLength<di)return;let i=new DataView(n.bytes);if(i.getUint32(0,!0)!==kw)return;let s=i.getUint32(4,!0),r=i.getFloat64(8,!0),o=await this.folder.read(e,di,di+s),a=JSON.parse(new TextDecoder().decode(o.bytes)),u=di+s,c=u+4*a.keys,h=a.textures.reduce((d,m)=>d+m.width*m.height*16,0),l=c+h;if(n.size!==l||a.keys!==a.position)return;let f=Number.isFinite(r)?r:0;if(a.identity!==this.identity)return{header:a,dataAt:c,entry:{name:e,keys:new Int32Array(0),bytes:l,data:h,used:f,foreign:!0}};let p=new Int32Array((await this.folder.read(e,u,c)).bytes);return{header:a,dataAt:c,entry:{name:e,keys:p,bytes:l,data:h,used:f}}}async match(e,n,i=0,s=1/0){if(this.limit<=0)return;let r=await this.entries(),o;for(let a of r.values()){let u=a.keys.length;a.foreign||u<=i||u>n||a.data>s||o&&u<=o.keys.length||vf(e,a.keys)&&(o=a)}if(o)try{let a=await this.readHeader(o.name);if(a?.entry.foreign){r.set(o.name,a.entry);return}if(!a)throw new Error("The file changed.");let{header:u,dataAt:c}=a,h=await this.folder.read(o.name,c),l=[],f=0;for(let p of u.textures){let d=p.width*p.height*16;l.push({...p,bytes:new Uint8Array(h.bytes,f,d)}),f+=d}if(f!==h.bytes.byteLength)throw new Error("The file is cut short.");return o.used=this.stamp(),await this.folder.writeAt(o.name,8,_w(o.used)).catch(()=>{}),{keys:Array.from(o.keys),position:u.position,textures:l}}catch{r.delete(o.name),await this.folder.remove(o.name);return}}async touch(e){let n=(await this.entries()).get(xf(e,this.identity));!n||n.foreign||n.keys.length!==e.length||!vf(e,n.keys)||(n.used=this.stamp(),await this.folder.writeAt(n.name,8,_w(n.used)).catch(()=>{}))}async has(e){let n=(await this.entries()).get(xf(e,this.identity));return!!n&&!n.foreign&&n.keys.length===e.length&&vf(e,n.keys)}async save(e,n){let i=n.reduce((d,m)=>d+m.bytes.byteLength,0);if(!e.length||e.some(d=>!Number.isInteger(d)||d<-(2**31)||d>=2**31))return;let s={identity:this.identity,position:e.length,keys:e.length,textures:n.map(({internal:d,width:m,height:g})=>({internal:d,width:m,height:g}))},r=JSON.stringify(s);for(;new TextEncoder().encode(r).byteLength%4;)r+=" ";let o=new TextEncoder().encode(r),a=di+o.byteLength+4*e.length+i;if(a>this.limit)return;let u=await this.entries(),c=xf(e,this.identity);await this.evict(a,c);let h=this.stamp(),l=new Uint8Array(di),f=new DataView(l.buffer);f.setUint32(0,kw,!0),f.setUint32(4,o.byteLength,!0),f.setFloat64(8,h,!0);let p=Int32Array.from(e);await this.folder.write(c,[l,o,new Uint8Array(p.buffer),...n.map(d=>d.bytes)]),u.set(c,{name:c,keys:p,bytes:a,data:i,used:h})}async clear(){let e=await this.entries();for(let[n,i]of[...e])i.foreign||(e.delete(n),await this.folder.remove(n))}async evict(e,n){let i=await this.entries(),s=[...i.values()].filter(o=>o.name!==n).sort((o,a)=>o.used-a.used),r=s.reduce((o,a)=>o+a.bytes,0);for(let o of s){if(r+e<=this.limit)break;r-=o.bytes,i.delete(o.name),await this.folder.remove(o.name)}}};async function ZM(t){try{await(await(await navigator.storage.getDirectory()).getDirectoryHandle($w)).removeEntry(Di(t),{recursive:!0})}catch{}}async function Tw(t,e,n,i,s){if(!(!t||!i||t.budget<=0||!e(i.saved)))try{if(await t.has(i.keys))return;await t.save(i.keys,await n.exportPrefix(i.saved))}catch(r){s(`Couldn't save a prompt prefix to disk: ${r instanceof Error?r.message:String(r)}`)}}function L$(t,e,n){for(let i=Math.min(n-1,t.length);i>0;i--){let s=t.slice(-i);if(e.some(r=>r.length>i&&r.startsWith(s)))return i}return 0}function Mw(t){let e=[...new Set(t??[])].filter(u=>u.length>0);if(!e.length)return null;let n=Math.max(...e.map(u=>u.length)),i="",s=!1,r=()=>{let u=-1;for(let c of e){let h=i.indexOf(c);h>=0&&(u<0||h<u)&&(u=h)}return u};function o(u){if(s)return{text:"",stopped:s};i+=u;let c=r();if(c>=0){s=!0;let f=i.slice(0,c);return i="",{text:f,stopped:s}}let h=L$(i,e,n),l=i.slice(0,i.length-h);return i=i.slice(l.length),{text:l,stopped:s}}function a(){let u=s?"":i;return i="",u}return{push:o,flush:a}}function ja(t){return t^=t>>>16,t=Math.imul(t,2146121005),t^=t>>>15,t=Math.imul(t,2221713035),t^=t>>>16,t>>>0}function Fw(t){if(!Number.isFinite(t))throw new RangeError("seed must be a finite number.");let e=BigInt(Math.trunc(t)),n=Number(BigInt.asUintN(32,e)),i=Number(BigInt.asUintN(32,e>>32n)),s=ja(ja(n^2654435769)^i);return r=>ja(s^ja(r+1663821227))/2**32}function Rw(){let t=new Map;return function(n,i,s,r){if(r?.aborted)return Promise.reject(r.reason);let o=t.get(n);if(o)o.last&&s(...o.last);else{let u=new AbortController,c=new Set,h={abort:u,listeners:c,promise:i((f,p)=>{h.last=[f,p];for(let d of c)d(f,p)},u.signal)};o=h,t.set(n,h);let l=()=>{t.get(n)===h&&t.delete(n)};h.promise.then(l,l)}let a=o;return a.listeners.add(s),r?new Promise((u,c)=>{let h=()=>{a.listeners.delete(s),r.removeEventListener("abort",l)},l=()=>{if(h(),a.listeners.size)return c(r.reason);t.get(n)===a&&t.delete(n),a.abort.abort(r.reason);let f=()=>c(r.reason);a.promise.then(f,f)};r.addEventListener("abort",l,{once:!0}),a.promise.then(f=>{h(),u(f)},f=>{h(),c(f)})}):a.promise.finally(()=>a.listeners.delete(s))}}var z$=new Set(["image-load","image-generate","image-stop","image-unload","image-claimed"]);function Cw(t){if(typeof t!="object"||t===null)return!1;let e=t;return e[ai]===!0&&typeof e.type=="string"&&z$.has(e.type)&&typeof e.id=="number"}function rF(t){if(typeof t!="object"||t===null)return!1;let e=t;return e[ai]===!0&&typeof e.type=="string"&&e.type.startsWith("image-")&&typeof e.id=="number"}var Ua="cfahlgren1/tessera-small-onnx",K$="bef21be58afea4d16be21f5fbe85eaa0cae69290",G$=[Ua],rr=(t,e)=>({repo:`https://huggingface.co/${Ua}/resolve/${K$}`,path:t,bytes:e}),Pw={[Ua]:{id:Ua,files:{denoiser:rr("tessera_w8.onnx",50834182),textEncoder:rr("clip_text_w8.onnx",64060515),tokenizer:rr("tokenizer.json",2224041),palette:rr("palette.json",8394),selftest:rr("selftest.json",2508)},license:"cc-by-nc-4.0"}},qw=t=>typeof t=="string"&&G$.includes(t);var j$=(()=>{let t=new Uint32Array(256);for(let e=0;e<256;e++){let n=e;for(let i=0;i<8;i++)n=n&1?3988292384^n>>>1:n>>>1;t[e]=n>>>0}return t})();function U$(t){let e=4294967295;for(let n of t)e=j$[(e^n)&255]^e>>>8;return(e^4294967295)>>>0}function yf(t,e){let n=new Uint8Array(12+e.length),i=new DataView(n.buffer);i.setUint32(0,e.length);for(let s=0;s<4;s++)n[4+s]=t.charCodeAt(s);return n.set(e,8),i.setUint32(8+e.length,U$(n.subarray(4,8+e.length))),n}async function W$(t){let e=new Blob([t]).stream().pipeThrough(new CompressionStream("deflate"));return new Uint8Array(await new Response(e).arrayBuffer())}async function Nw(t,e,n,i=1){if(t.length!==e*n*4)throw new Error(`A ${e} \xD7 ${n} image has ${t.length} bytes, not ${e*n*4}.`);if(!Number.isInteger(i)||i<1)throw new Error(`The scale must be a whole number of at least 1, not ${i}.`);let s=e*i,r=n*i,o=new Uint8Array(r*(1+s*4));for(let f=0;f<r;f++){let p=f*(1+s*4);for(let d=0;d<s;d++)o.set(t.subarray((Math.floor(f/i)*e+Math.floor(d/i))*4,(Math.floor(f/i)*e+Math.floor(d/i))*4+4),p+1+d*4)}let a=new Uint8Array(13),u=new DataView(a.buffer);u.setUint32(0,s),u.setUint32(4,r),a.set([8,6,0,0,0],8);let c=[new Uint8Array([137,80,78,71,13,10,26,10]),yf("IHDR",a),yf("IDAT",await W$(o)),yf("IEND",new Uint8Array(0))],h=new Uint8Array(c.reduce((f,p)=>f+p.length,0)),l=0;for(let f of c)h.set(f,l),l+=f.length;return h}var H$=`
vec4 signed8(uint word) {
  vec4 b = vec4((uvec4(word) >> uvec4(0u, 8u, 16u, 24u)) & 255u);
  return b - 256.0 * step(128.0, b);
}`,Q$=`
vec4 silu(vec4 x) { return x / (1.0 + exp(-x)); }
vec4 quickGelu(vec4 x) { return x / (1.0 + exp(-1.702 * x)); }`;function Ow(t){return`${j}
uniform sampler2D uA;
uniform usampler2D uW;
uniform sampler2D uS;
${t.bias?"uniform sampler2D uBias;":""}
${t.residual||t.gate?"uniform sampler2D uR;":""}
${t.gate?`uniform sampler2D uMod;
uniform sampler2D uModBias;
uniform int uSeq;
uniform int uGate;
uniform int uDimTexels;`:""}
uniform int uSteps;
uniform int uOut0;
out vec4 o;
${H$}
${Q$}
void main() {
  int g = int(gl_FragCoord.x) - uOut0;
  int m = int(gl_FragCoord.y);
  vec4 acc = vec4(0.0);
  for (int t = 0; t < uSteps; t++) {
    vec4 a[4];
    for (int i = 0; i < 4; i++) {
      vec4 v = texelFetch(uA, ivec2(4 * t + i, m), 0);
      ${t.siluIn?"v = silu(v);":""}
      ${t.axis==="in"?"v *= texelFetch(uS, ivec2(4 * t + i, 0), 0);":""}
      a[i] = v;
    }
    for (int r = 0; r < 4; r++) {
      uvec4 w = texelFetch(uW, ivec2(t, 4 * g + r), 0);
      acc[r] += dot(signed8(w.x), a[0]) + dot(signed8(w.y), a[1]) + dot(signed8(w.z), a[2]) + dot(signed8(w.w), a[3]);
    }
  }
  ${t.axis==="out"?"acc *= texelFetch(uS, ivec2(g, 0), 0);":""}
  ${t.bias?"acc += texelFetch(uBias, ivec2(g, 0), 0);":""}
  ${t.act==="silu"?"acc = silu(acc);":t.act==="quickGelu"?"acc = quickGelu(acc);":""}
  ${t.gate?`int b = m / uSeq;
  vec4 gate = texelFetch(uMod, ivec2(uGate * uDimTexels + g, b), 0) + texelFetch(uModBias, ivec2(uGate * uDimTexels + g, 0), 0);
  acc = texelFetch(uR, ivec2(g, m), 0) + gate * acc;`:t.residual?"acc += texelFetch(uR, ivec2(g, m), 0);":""}
  o = acc;
}`}function Bw(t){return`${j}
uniform sampler2D uX;
${t.weight?"uniform sampler2D uW;":""}
${t.modulate?`uniform sampler2D uMod;
uniform int uSeq;
uniform int uShift;
uniform int uScale;`:""}
${t.modBias?"uniform sampler2D uModBias;":""}
uniform int uTexels;
uniform float uEps;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  float s = 0.0;
  for (int t = 0; t < uTexels; t++) {
    vec4 v = texelFetch(uX, ivec2(t, r), 0);
    s += dot(v, v);
  }
  vec4 y = texelFetch(uX, ivec2(x, r), 0) * inversesqrt(s / float(4 * uTexels) + uEps);
  ${t.weight?"y *= texelFetch(uW, ivec2(x, 0), 0);":""}
  ${t.modulate?`int b = r / uSeq;
  vec4 scale = texelFetch(uMod, ivec2(uScale * uTexels + x, b), 0);
  vec4 shift = texelFetch(uMod, ivec2(uShift * uTexels + x, b), 0);
  ${t.modBias?`scale += texelFetch(uModBias, ivec2(uScale * uTexels + x, 0), 0);
  shift += texelFetch(uModBias, ivec2(uShift * uTexels + x, 0), 0);`:""}
  y = y * (1.0 + scale) + shift;`:""}
  o = y;
}`}var Dw=`${j}
uniform sampler2D uX;
uniform sampler2D uW;
uniform sampler2D uB;
uniform int uTexels;
uniform float uEps;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  vec4 s = vec4(0.0);
  for (int t = 0; t < uTexels; t++) s += texelFetch(uX, ivec2(t, r), 0);
  float mean = dot(s, vec4(1.0)) / float(4 * uTexels);
  float v = 0.0;
  for (int t = 0; t < uTexels; t++) {
    vec4 d = texelFetch(uX, ivec2(t, r), 0) - mean;
    v += dot(d, d);
  }
  vec4 y = (texelFetch(uX, ivec2(x, r), 0) - mean) * inversesqrt(v / float(4 * uTexels) + uEps);
  o = y * texelFetch(uW, ivec2(x, 0), 0) + texelFetch(uB, ivec2(x, 0), 0);
}`,Iw=`${j}
uniform sampler2D uQKV;
uniform sampler2D uQN;
uniform sampler2D uKN;
uniform sampler2D uRope;
uniform int uSeq;
uniform int uDimTexels;
uniform float uEps;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  bool isK = x >= uDimTexels;
  int c = isK ? x - uDimTexels : x;
  int head = c / 16;
  int t = c - head * 16;
  int base = (isK ? uDimTexels : 0) + head * 16;
  float s = 0.0;
  for (int i = 0; i < 16; i++) {
    vec4 v = texelFetch(uQKV, ivec2(base + i, r), 0);
    s += dot(v, v);
  }
  float inv = inversesqrt(s / 64.0 + uEps);
  int pair = t < 8 ? t : t - 8;
  vec4 self = texelFetch(uQKV, ivec2(base + t, r), 0) * inv * (isK ? texelFetch(uKN, ivec2(t, 0), 0) : texelFetch(uQN, ivec2(t, 0), 0));
  int other = t < 8 ? t + 8 : t - 8;
  vec4 mate = texelFetch(uQKV, ivec2(base + other, r), 0) * inv * (isK ? texelFetch(uKN, ivec2(other, 0), 0) : texelFetch(uQN, ivec2(other, 0), 0));
  int pos = r - (r / uSeq) * uSeq;
  vec4 cs = texelFetch(uRope, ivec2(pair, pos), 0);
  vec4 sn = texelFetch(uRope, ivec2(8 + pair, pos), 0);
  // First half: x1\xB7cos \u2212 x2\xB7sin; second half: x1\xB7sin + x2\xB7cos (x1 = mate there).
  o = t < 8 ? self * cs - mate * sn : mate * sn + self * cs;
}`;function Lw(t){return`${j}
uniform sampler2D uQ;
uniform sampler2D uK;
uniform int uRows;
uniform int uQ0;
uniform int uSeq;
uniform int uQBase;
uniform int uKBase;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int head = y / uRows;
  int q = uQ0 + y - head * uRows;
  int b = q / uSeq;
  int qpos = q - b * uSeq;
  vec4 qv[16];
  for (int i = 0; i < 16; i++) qv[i] = texelFetch(uQ, ivec2(uQBase + head * 16 + i, q), 0);
  vec4 r = vec4(-1e30);
  for (int c = 0; c < 4; c++) {
    int key = 4 * x + c;
    if (key < uSeq${t.causal?" && key <= qpos":""}) {
      float s = 0.0;
      for (int i = 0; i < 16; i++) s += dot(qv[i], texelFetch(uK, ivec2(uKBase + head * 16 + i, b * uSeq + key), 0));
      r[c] = 0.125 * s;
    }
  }
  o = r;
}`}var zw=`${j}
uniform sampler2D uS;
uniform int uWidth;
out vec4 o;
void main() {
  int y = int(gl_FragCoord.y);
  vec4 mx = vec4(-1e30);
  for (int x = 0; x < uWidth; x++) mx = max(mx, texelFetch(uS, ivec2(x, y), 0));
  float top = max(max(mx.x, mx.y), max(mx.z, mx.w));
  vec4 sum = vec4(0.0);
  for (int x = 0; x < uWidth; x++) sum += exp(texelFetch(uS, ivec2(x, y), 0) - top);
  o = vec4(top, 1.0 / dot(sum, vec4(1.0)), 0.0, 0.0);
}`,Kw=`${j}
uniform sampler2D uS;
uniform sampler2D uStats;
uniform sampler2D uV;
uniform int uWidth;
uniform int uRows;
uniform int uQ0;
uniform int uSeq;
uniform int uVBase;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int q = int(gl_FragCoord.y);
  int head = x / 16;
  int y = head * uRows + q - uQ0;
  int b = q / uSeq;
  vec4 st = texelFetch(uStats, ivec2(0, y), 0);
  vec4 acc = vec4(0.0);
  for (int t = 0; t < uWidth; t++) {
    vec4 p = exp(texelFetch(uS, ivec2(t, y), 0) - st.x);
    for (int c = 0; c < 4; c++) {
      int key = 4 * t + c;
      if (key < uSeq) acc += p[c] * texelFetch(uV, ivec2(uVBase + x, b * uSeq + key), 0);
    }
  }
  o = acc * st.y;
}`,Gw=`${j}
uniform sampler2D uX;
uniform sampler2D uK;
uniform sampler2D uB;
uniform int uSeq;
uniform int uPrefix;
uniform int uGrid;
uniform int uHidden;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  int pos = r - (r / uSeq) * uSeq;
  vec4 gate = texelFetch(uX, ivec2(uHidden + x, r), 0);
  if (pos >= uPrefix) {
    int p = pos - uPrefix;
    int i = p / uGrid;
    int j = p - i * uGrid;
    vec4 conv = texelFetch(uB, ivec2(x, 0), 0);
    for (int dy = -1; dy <= 1; dy++) {
      for (int dx = -1; dx <= 1; dx++) {
        int yy = i + dy;
        int xx = j + dx;
        if (yy >= 0 && yy < uGrid && xx >= 0 && xx < uGrid)
          conv += texelFetch(uK, ivec2(x, (dy + 1) * 3 + dx + 1), 0) * texelFetch(uX, ivec2(uHidden + x, r + dy * uGrid + dx), 0);
      }
    }
    gate += conv;
  }
  o = texelFetch(uX, ivec2(x, r), 0) * (gate / (1.0 + exp(-gate)));
}`,jw=`${j}
uniform sampler2D uReg;
uniform sampler2D uText;
uniform sampler2D uNullText;
uniform sampler2D uEmbed;
uniform sampler2D uPos;
uniform sampler2D uSc;
uniform sampler2D uTok;
uniform int uSeq;
uniform int uRegisters;
uniform int uTextLen;
uniform int uCount;
uniform int uMask;
uniform int uPixels;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  int b = r / uSeq;
  int pos = r - b * uSeq;
  if (pos < uRegisters) {
    o = texelFetch(uReg, ivec2(x, pos), 0);
  } else if (pos < uRegisters + uTextLen) {
    int t = pos - uRegisters;
    o = b < uCount ? texelFetch(uText, ivec2(x, t), 0) : texelFetch(uNullText, ivec2(x, t), 0);
  } else {
    int p = pos - uRegisters - uTextLen;
    vec4 toks = texelFetch(uTok, ivec2(p / 4, b), 0);
    int tok = int(toks[p - (p / 4) * 4] + 0.5);
    vec4 v = texelFetch(uEmbed, ivec2(x, tok), 0) + texelFetch(uPos, ivec2(x, p), 0);
    if (tok == uMask) v += texelFetch(uSc, ivec2(x, b * uPixels + p), 0);
    o = v;
  }
}`,Uw=`${j}
uniform sampler2D uX;
uniform int uSeq;
uniform int uFrom;
uniform int uN;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  int b = r / uN;
  o = texelFetch(uX, ivec2(x, b * uSeq + uFrom + r - b * uN), 0);
}`,Ww=`${j}
uniform sampler2D uX;
uniform int uSeq;
uniform int uFrom;
uniform int uGrid;
uniform int uDimTexels;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  int hw = uGrid / 2;
  int b = r / (hw * hw);
  int tok = r - b * hw * hw;
  int gi = tok / hw;
  int gj = tok - gi * hw;
  int s = x / uDimTexels;
  int c = x - s * uDimTexels;
  int i = 2 * gi + s / 2;
  int j = 2 * gj + (s - (s / 2) * 2);
  o = texelFetch(uX, ivec2(c, b * uSeq + uFrom + i * uGrid + j), 0);
}`,Hw=`${j}
uniform sampler2D uPre;
uniform sampler2D uImg;
uniform int uSeq;
uniform int uPreSeq;
uniform int uPrefix;
uniform int uN;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  int b = r / uSeq;
  int pos = r - b * uSeq;
  o = pos < uPrefix ? texelFetch(uPre, ivec2(x, b * uPreSeq + pos), 0) : texelFetch(uImg, ivec2(x, b * uN + pos - uPrefix), 0);
}`,Qw=`${j}
uniform sampler2D uCore;
uniform sampler2D uSkip;
uniform sampler2D uUp;
uniform int uSeq;
uniform int uCoreSeq;
uniform int uPrefix;
uniform int uGrid;
uniform int uDimTexels;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  int b = r / uSeq;
  int pos = r - b * uSeq;
  if (pos < uPrefix) {
    o = texelFetch(uCore, ivec2(x, b * uCoreSeq + pos), 0);
  } else {
    int p = pos - uPrefix;
    int i = p / uGrid;
    int j = p - i * uGrid;
    int hw = uGrid / 2;
    int tok = (i / 2) * hw + j / 2;
    int s = (i - (i / 2) * 2) * 2 + (j - (j / 2) * 2);
    o = texelFetch(uSkip, ivec2(x, r), 0) + texelFetch(uUp, ivec2(s * uDimTexels + x, b * hw * hw + tok), 0);
  }
}`,lF=`${j}
uniform sampler2D uA;
uniform sampler2D uB;
uniform int uRowsB;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int r = int(gl_FragCoord.y);
  o = texelFetch(uA, ivec2(x, r), 0) + texelFetch(uB, ivec2(x, r - (r / uRowsB) * uRowsB), 0);
}`;var fe={vocab:512,grid:16,dim:512,heads:8,headDim:64,depthIn:2,depthCore:8,depthOut:2,patch:2,hidden:1536,registers:4,textDim:512,textLen:24,ropeTheta:100,eps:1e-6},Wa=class{nodes=new Map;producers=new Map;consumers=new Map;g;constructor(e){this.g=ii(e);for(let n of this.g.nodes){this.nodes.set(n.name,n);for(let i of n.outputs)this.producers.set(i,n);for(let i of n.inputs){let s=this.consumers.get(i)??[];s.push(n),this.consumers.set(i,s)}}}node(e){let n=this.nodes.get(e);if(!n)throw new Error(`Tessera: the graph has no node ${e}.`);return n}tensorFloats(e){if(e.floatData?.length)return Float32Array.from(e.floatData);if(!e.raw)throw new Error(`Tessera: ${e.name} has no inline data.`);if(e.dataType===Me.FLOAT16)return Ot(e.raw);if(e.dataType===Me.FLOAT)return new Float32Array(e.raw.slice().buffer);throw new Error(`Tessera: ${e.name} has data type ${e.dataType}, expected float or float16.`)}value(e){let n=this.g.initializers.get(e);if(n)return{kind:"float",dims:n.dims,data:this.tensorFloats(n)};let i=this.producers.get(e);if(!i)throw new Error(`Tessera: nothing makes ${e}.`);if(i.opType==="Cast")return this.value(i.inputs[0]);if(i.opType==="Constant"){let s=i.attributes.get("value")?.t;if(!s)throw new Error(`Tessera: the Constant ${i.name} has no tensor.`);return{kind:"float",dims:s.dims,data:this.tensorFloats(s)}}if(i.opType==="DequantizeLinear"){let s=this.g.initializers.get(i.inputs[0]),r=this.value(i.inputs[1]);if(!s?.raw||s.dataType!==Me.INT8||r.kind!=="float")throw new Error(`Tessera: ${i.name} isn't an int8 weight with float scales.`);if(i.inputs[2]){let a=this.g.initializers.get(i.inputs[2]);if(a?.raw&&a.raw.some(u=>u!==0))throw new Error(`Tessera: ${i.name} has zero points.`)}let o=i.attributes.get("axis")?.i??1;return{kind:"q8",dims:s.dims,q:new Int8Array(s.raw.buffer,s.raw.byteOffset,s.raw.byteLength),scale:r.data,axis:o}}throw new Error(`Tessera: ${e} comes from a ${i.opType}, not a constant.`)}floats(e){let n=this.value(e);if(n.kind!=="float")throw new Error(`Tessera: ${e} is quantized, expected floats.`);return n.data}input(e,n){return this.floats(this.node(e).inputs[n])}addedBias(e){for(let n of this.consumers.get(e.outputs[0])??[]){if(n.opType!=="Add")continue;let i=n.inputs.find(s=>s!==e.outputs[0]);if(i)try{return this.floats(i)}catch{}}return null}matmul(e,n=!0){let i=this.node(e),s=this.value(i.inputs[1]);if(s.kind!=="q8"||s.dims.length!==2)throw new Error(`Tessera: ${e}'s weight isn't a 2D int8 tensor.`);let[r,o]=s.dims,a=new Int8Array(o*r);for(let u=0;u<r;u++)for(let c=0;c<o;c++)a[c*r+u]=s.q[u*o+c];return Vw(o,r,a,s.axis===1?"out":"in",s.scale,n?this.addedBias(i):null)}gemm(e){let n=this.node(e);if(n.attributes.get("transB")?.i!==1)throw new Error(`Tessera: ${e} isn't a Gemm with transB.`);let i=this.value(n.inputs[1]);if(i.kind!=="q8"||i.dims.length!==2)throw new Error(`Tessera: ${e}'s weight isn't a 2D int8 tensor.`);let[s,r]=i.dims;return Vw(s,r,i.q.slice(),i.axis===0?"out":"in",i.scale,n.inputs[2]?this.floats(n.inputs[2]):null)}table(e){let n=this.value(e);if(n.kind==="float")return{rows:n.dims[0],cols:n.dims[1],data:n.data};let[i,s]=n.dims,r=new Float32Array(i*s);for(let o=0;o<i;o++)for(let a=0;a<s;a++)r[o*s+a]=n.q[o*s+a]*n.scale[n.axis===0?o:a];return{rows:i,cols:s,data:r}}quantized(e){let n=this.value(e);if(n.kind!=="q8")throw new Error(`Tessera: ${e} isn't int8.`);return n}};function Vw(t,e,n,i,s,r){if(s.length!==(i==="out"?t:e))throw new Error(`Tessera: a ${t} \xD7 ${e} weight has ${s.length} scales.`);if(r&&r.length!==t)throw new Error(`Tessera: a ${t}-output projection has ${r.length} biases.`);return{N:t,K:e,q:n,axis:i,scale:s,bias:r}}var X$=t=>t/(1+Math.exp(-t));function Xw(t,e,n=0){let i=new Float32Array(t.N);for(let s=0;s<t.N;s++){let r=0;for(let o=0;o<t.K;o++)r+=e[n+o]*t.q[s*t.K+o]*(t.axis==="in"?t.scale[o]:1);i[s]=r*(t.axis==="out"?t.scale[s]:1)+(t.bias?.[s]??0)}return i}function Yw(t){let e=new Wa(t),n=fe,i=e.input("/m/color_mlp/color_mlp.0/Gemm",0),s=e.gemm("/m/color_mlp/color_mlp.0/Gemm"),r=e.gemm("/m/color_mlp/color_mlp.2/Gemm"),o=e.table(e.node("/m/Add").inputs[0]),a=e.input("/m/Concat",1);if(o.rows!==n.vocab||o.cols!==n.dim||a.length!==n.dim||i.length!==n.vocab*s.K)throw new Error("Tessera: the embedding table isn't the config's shape.");let u=new Float32Array((n.vocab+1)*n.dim);for(let f=0;f<n.vocab;f++){let p=Xw(s,i,f*s.K).map(X$),d=Xw(r,p);for(let m=0;m<n.dim;m++)u[f*n.dim+m]=o.data[f*n.dim+m]+d[m]}u.set(a,n.vocab*n.dim);let c=f=>({qkv:e.matmul(`/m/${f}/attn/qkv/MatMul`),qNorm:e.input(`/m/${f}/attn/q_norm/Mul_1`,1),kNorm:e.input(`/m/${f}/attn/k_norm/Mul_1`,1),proj:e.matmul(`/m/${f}/attn/proj/MatMul`),w12:e.matmul(`/m/${f}/mlp/w12/MatMul`),w3:e.matmul(`/m/${f}/mlp/w3/MatMul`),dwWeight:e.floats(`m.${f}.mlp.dw.weight`),dwBias:e.floats(`m.${f}.mlp.dw.bias`),modBias:e.floats(`m.${f}.mod_bias`)}),h=(f,p)=>Array.from({length:p},(d,m)=>c(`${f}.${m}`)),l={embed:u,pos:e.floats("m.pos_emb"),scProj:e.matmul("/m/sc_proj/MatMul",!1),textNorm:e.input("/m/text_norm/Mul_1",1),textProj:e.matmul("/m/text_proj/MatMul"),nullText:e.floats("m.null_text"),poolNorm:e.input("/m/pool_mlp/pool_mlp.0/Mul_1",1),pool1:e.gemm("/m/pool_mlp/pool_mlp.1/Gemm"),pool3:e.gemm("/m/pool_mlp/pool_mlp.3/Gemm"),nullCond:e.floats("m.null_cond"),ratio0:e.gemm("/m/ratio_mlp/ratio_mlp.0/Gemm"),ratio2:e.gemm("/m/ratio_mlp/ratio_mlp.2/Gemm"),registers:e.floats("m.registers"),tBlock:e.gemm("/m/t_block/t_block.1/Gemm"),blocksIn:h("blocks_in",n.depthIn),downNorm:e.input("/m/down/down.0/Mul_1",1),down:e.matmul("/m/down/down.1/MatMul"),blocksCore:h("blocks_core",n.depthCore),up:e.matmul("/m/up/MatMul"),blocksOut:h("blocks_out",n.depthOut),finalMod:e.gemm("/m/final_mod/final_mod.1/Gemm"),head:e.matmul("/m/head/MatMul")};return Y$(l),l}function Y$(t){let e=fe,n=(i,s,r,o)=>{if(i.N!==s||i.K!==r)throw new Error(`Tessera: ${o} is ${i.N} \xD7 ${i.K}, expected ${s} \xD7 ${r}.`)};n(t.scProj,e.dim,e.vocab,"sc_proj"),n(t.textProj,e.dim,e.textDim,"text_proj"),n(t.tBlock,6*e.dim,e.dim,"t_block"),n(t.down,e.dim,e.patch*e.patch*e.dim,"down"),n(t.up,e.patch*e.patch*e.dim,e.dim,"up"),n(t.finalMod,2*e.dim,e.dim,"final_mod"),n(t.head,e.vocab,e.dim,"head");for(let i of[...t.blocksIn,...t.blocksCore,...t.blocksOut])if(n(i.qkv,3*e.dim,e.dim,"qkv"),n(i.proj,e.dim,e.dim,"proj"),n(i.w12,2*e.hidden,e.dim,"w12"),n(i.w3,e.dim,e.hidden,"w3"),i.dwWeight.length!==e.hidden*9||i.modBias.length!==6*e.dim||i.qNorm.length!==e.headDim)throw new Error("Tessera: a block's weights aren't the config's shape.");if(t.pos.length!==e.grid*e.grid*e.dim||t.nullText.length!==e.textLen*e.dim||t.registers.length!==e.registers*e.dim)throw new Error("Tessera: the denoiser's tables aren't the config's shape.")}function Jw(t){let e=new Wa(t),n=e.node("/m/embeddings/token_embedding/Gather").inputs[0],i=e.quantized(n);if(i.axis!==0)throw new Error("Tessera: CLIP's token embeddings aren't quantized per token.");let[s,r]=i.dims,o=e.table(e.node("/m/embeddings/position_embedding/Gather").inputs[0]).data,a=h=>{let l=e.node(`/m/${h}/LayerNormalization`);return{weight:e.floats(l.inputs[1]),bias:e.floats(l.inputs[2]),eps:l.attributes.get("epsilon")?.f??1e-5}},u=[];for(let h=0;e.nodes.has(`/m/encoder/layers.${h}/self_attn/q_proj/MatMul`);h++){let l=`/m/encoder/layers.${h}`;u.push({ln1:a(`encoder/layers.${h}/layer_norm1`),q:e.matmul(`${l}/self_attn/q_proj/MatMul`),k:e.matmul(`${l}/self_attn/k_proj/MatMul`),v:e.matmul(`${l}/self_attn/v_proj/MatMul`),out:e.matmul(`${l}/self_attn/out_proj/MatMul`),ln2:a(`encoder/layers.${h}/layer_norm2`),fc1:e.matmul(`${l}/mlp/fc1/MatMul`),fc2:e.matmul(`${l}/mlp/fc2/MatMul`)})}let c=a("final_layer_norm");if(!u.length)throw new Error("Tessera: CLIP's graph has no layers.");return{tokens:{q:i.q.slice(),scale:i.scale,vocab:s},positions:o,layers:u,final:c,width:r,heads:r/64,eps:c.eps}}var Ut=fe.dim,ee=Ut/4,mt=fe.grid*fe.grid,tn=fe.registers+fe.textLen,bt=tn+mt,Pt=fe.grid/fe.patch,Gn=tn+Pt*Pt;function Zw(t,e,n){let i=fe.headDim/2,s=fe.headDim/4,r=new Float32Array((t+e*e)*2*i);for(let a=0;a<t+e*e;a++)r.fill(1,a*2*i,a*2*i+i);let o=(n-1)/2;for(let a=0;a<e;a++)for(let u=0;u<e;u++){let c=(t+a*e+u)*2*i;for(let h=0;h<s;h++){let l=1/fe.ropeTheta**(h/s),f=(a*n+o)*l,p=(u*n+o)*l;r[c+h]=Math.cos(f),r[c+s+h]=Math.cos(p),r[c+i+h]=Math.sin(f),r[c+i+s+h]=Math.sin(p)}}return r}function J$(t){let e=new Float32Array(16),n=t*2-1;for(let i=0;i<8;i++)e[i]=Math.sin(n*2**i*Math.PI),e[8+i]=Math.cos(n*2**i*Math.PI);return e}function Z$(t,e,n=4*Ut){let i=t*bt,s=t*Gn,r=t*Pt*Pt,o=t*mt,a=fe.textLen,u=fe.patch*fe.patch*Ut/4,c=[[ee,i],[ee,i],[ee,s],[3*ee,i],[2*ee,i],[ee,i],[2*fe.hidden/4,i],[fe.hidden/4,i],[4,t],[ee,t],[ee,t],[ee,t],[6*Ut/4,t],[2*Ut/4,t],[ee,o],[ee,o],[mt/4,t],[ee,i],[u,r],[u,r],[ee,r],[ee,s],[ee,r],[u,r],[ee,i],[ee,o],[ee,o],[fe.vocab/4,o],[ee,a],[ee,a],[ee,a],[3*ee,a],[ee,a],[n/4,a],[ee,a],[ee,a],[ee,a],[ee,1],[ee,1],[ee,1],[ee,1]],h=fe.heads,l=p=>Math.min(p,Math.floor(e/h))*h,f=Math.max(l(i),l(s),l(a));return c.push([Math.ceil(Math.max(bt,Gn,a)/4),f],[1,f]),c.reduce((p,[d,m])=>p+d*m*16,0)}function ex(t,e){let n=o=>o.N*o.K+(o.axis==="out"?o.N:o.K)*4+(o.bias?o.N*4:0),i=o=>n(o.qkv)+n(o.proj)+n(o.w12)+n(o.w3)+(o.dwWeight.length+o.dwBias.length+o.modBias.length+2*fe.headDim)*4,s=(t.embed.length+t.pos.length+t.nullText.length+t.registers.length+t.textNorm.length+t.poolNorm.length+t.downNorm.length)*4;for(let o of[t.scProj,t.textProj,t.pool1,t.pool3,t.ratio0,t.ratio2,t.tBlock,t.down,t.up,t.finalMod,t.head])s+=n(o);for(let o of[...t.blocksIn,...t.blocksCore,...t.blocksOut])s+=i(o);let r=0;for(let o of e.layers)r+=[o.q,o.k,o.v,o.out,o.fc1,o.fc2].reduce((a,u)=>a+n(u),0)+4*e.width*4;return{denoiser:s,text:r}}var Ha=class{gpu;weights=[];work=new Map;den;clip;text=null;signal;constructor(e){this.gpu=e}get bytes(){let e=0;for(let n of this.work.values())e+=n.bytes;return{weights:this.weights.reduce((n,i)=>n+i.bytes,0),work:e}}keep(e){return this.weights.push(e),e}floats(e,n=1){let i=e.length/n/4;return this.keep(this.gpu.texture(q.RGBA32F,i,n,{format:q.RGBA,type:q.FLOAT,pixels:e}))}linear(e){if(e.K%16||e.N%4)throw new Error(`Tessera: a ${e.N} \xD7 ${e.K} projection isn't in groups of 16 inputs and 4 outputs.`);let n=new Uint32Array(e.q.buffer,e.q.byteOffset,e.q.byteLength/4);return{N:e.N,K:e.K,axis:e.axis,w:this.keep(this.gpu.texture(q.RGBA32UI,e.K/16,e.N,{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:n})),s:this.floats(e.scale),bias:e.bias?this.floats(e.bias):null}}uploadBlock(e){let n=fe.hidden,i=new Float32Array(9*n);for(let s=0;s<n;s++)for(let r=0;r<9;r++)i[r*n+s]=e.dwWeight[s*9+r];return{qkv:this.linear(e.qkv),qNorm:this.floats(e.qNorm),kNorm:this.floats(e.kNorm),proj:this.linear(e.proj),w12:this.linear(e.w12),w3:this.linear(e.w3),kernel:this.floats(i,9),convBias:this.floats(e.dwBias),modBias:this.floats(e.modBias)}}async load(e,n,i){let s=async()=>{i?.throwIfAborted(),await this.gpu.pace(1,!0)},r=async u=>{let c=[];for(let h of u)c.push(this.uploadBlock(h)),await s();return c};this.den={embed:this.floats(e.embed,fe.vocab+1),pos:this.floats(e.pos,mt),scProj:this.linear(e.scProj),textNorm:this.floats(e.textNorm),textProj:this.linear(e.textProj),nullText:this.floats(e.nullText,fe.textLen),poolNorm:this.floats(e.poolNorm),pool1:this.linear(e.pool1),pool3:this.linear(e.pool3),nullCond:e.nullCond,ratio0:this.linear(e.ratio0),ratio2:this.linear(e.ratio2),registers:this.floats(e.registers,fe.registers),tBlock:this.linear(e.tBlock),blocksIn:await r(e.blocksIn),downNorm:this.floats(e.downNorm),down:this.linear(e.down),blocksCore:await r(e.blocksCore),up:this.linear(e.up),blocksOut:await r(e.blocksOut),finalMod:this.linear(e.finalMod),head:this.linear(e.head),ropeIn:this.floats(Zw(tn,fe.grid,1),bt),ropeCore:this.floats(Zw(tn,Pt,fe.patch),Gn)};let o=u=>({weight:this.floats(u.weight),bias:this.floats(u.bias)}),a=[];for(let u of n.layers)a.push({ln1:o(u.ln1),q:this.linear(u.q),k:this.linear(u.k),v:this.linear(u.v),out:this.linear(u.out),ln2:o(u.ln2),fc1:this.linear(u.fc1),fc2:this.linear(u.fc2)}),await s();if(n.width!==fe.textDim||n.heads!==fe.heads)throw new Error("Tessera: CLIP's width or heads aren't the denoiser's.");this.clip={layers:a,final:o(n.final),tokens:n.tokens,positions:n.positions,width:n.width,eps:n.eps}}dispose(){for(let e of this.weights)this.gpu.delete(e);for(let e of this.work.values())this.gpu.delete(e);this.weights=[],this.work.clear(),this.text=null}tex(e,n,i){let s=this.work.get(e);if(s&&s.width>=n&&s.height>=i)return s;let r=this.gpu.texture(q.RGBA32F,Math.max(n,s?.width??0),Math.max(i,s?.height??0));return s&&this.gpu.delete(s),this.work.set(e,r),r}get maxBatch(){return Math.floor(this.gpu.limits.maxTextureSize/bt)}workBytesFor(e){return Z$(Math.min(e,this.maxBatch),this.gpu.limits.maxTextureSize,this.clip?.layers[0]?.fc1.N??4*Ut)}upload(e,n,i){let s=n.length/i/4,r=this.tex(e,s,i);return this.gpu.write(r,{x:0,y:0,width:s,height:i},{format:q.RGBA,type:q.FLOAT,pixels:n}),r}async run(e,n){this.signal?.throwIfAborted(),await this.gpu.runAsync({name:e,...n})}async mm(e,n,i,s,r={}){let o=r.residual??null;await this.run("tessera-matmul",{program:this.gpu.program(Ow({axis:e.axis,bias:!!e.bias,act:r.act??"none",residual:!!o&&!r.gate,gate:!!r.gate,siluIn:!!r.siluIn})),inputs:{uA:n,uW:e.w,uS:e.s,...e.bias&&{uBias:e.bias},...o&&{uR:o},...r.gate&&{uMod:r.gate.mod,uModBias:r.gate.bias}},uniforms:{uSteps:{int:e.K/16},uOut0:{int:r.out0??0},...r.gate&&{uSeq:{int:r.gate.seq},uGate:{int:r.gate.chunk},uDimTexels:{int:e.N/4}}},output:i,rect:{x:r.out0??0,y:0,width:e.N/4,height:s},work:e.K/16*9})}async rmsNorm(e,n,i,s,r){await this.run("tessera-norm",{program:this.gpu.program(Bw({weight:!!r.weight,modulate:!!r.mod,modBias:!!r.mod?.bias})),inputs:{uX:e,...r.weight&&{uW:r.weight},...r.mod&&{uMod:r.mod.mod},...r.mod?.bias&&{uModBias:r.mod.bias}},uniforms:{uTexels:{int:s},uEps:fe.eps,...r.mod&&{uSeq:{int:r.mod.seq},uShift:{int:r.mod.shift},uScale:{int:r.mod.scale}}},output:n,rect:{x:0,y:0,width:s,height:i},work:s})}async layerNorm(e,n,i,s,r){await this.run("tessera-layer-norm",{program:this.gpu.program(Dw),inputs:{uX:e,uW:n.weight,uB:n.bias},uniforms:{uTexels:{int:ee},uEps:r},output:i,rect:{x:0,y:0,width:ee,height:s},work:2*ee})}async attend(e,n,i,s,r,o,a,u,c,h){let l=fe.heads,f=Math.ceil(c/4),p=Math.min(u,Math.floor(this.gpu.limits.maxTextureSize/l)),d=this.tex("scores",f,p*l),m=this.tex("stats",1,p*l);for(let g=0;g<u;g+=p){let w=Math.min(p,u-g);await this.run("tessera-scores",{program:this.gpu.program(Lw({causal:h})),inputs:{uQ:e,uK:i},uniforms:{uRows:{int:w},uQ0:{int:g},uSeq:{int:c},uQBase:{int:n},uKBase:{int:s}},output:d,rect:{x:0,y:0,width:f,height:w*l},work:80}),await this.run("tessera-stats",{program:this.gpu.program(zw),inputs:{uS:d},uniforms:{uWidth:{int:f}},output:m,rect:{x:0,y:0,width:1,height:w*l},work:2*f}),await this.run("tessera-values",{program:this.gpu.program(Kw),inputs:{uS:d,uStats:m,uV:r},uniforms:{uWidth:{int:f},uRows:{int:w},uQ0:{int:g},uSeq:{int:c},uVBase:{int:o}},output:a,rect:{x:0,y:g,width:ee,height:w},work:f+c})}}async block(e,n,i,s,r,o,a){let u=this.tex("h",ee,i),c=this.tex(`x1-${s}`,ee,i),h=this.tex("qkv",3*ee,i),l=this.tex("qk",2*ee,i),f=this.tex("att",ee,i),p=this.tex("w12",2*fe.hidden/4,i),d=this.tex("gated",fe.hidden/4,i),m=(g,w)=>({mod:a,bias:e.modBias,seq:s,shift:g,scale:w});await this.rmsNorm(n,u,i,ee,{mod:m(0,1)}),await this.mm(e.qkv,u,h,i),await this.run("tessera-qk",{program:this.gpu.program(Iw),inputs:{uQKV:h,uQN:e.qNorm,uKN:e.kNorm,uRope:o},uniforms:{uSeq:{int:s},uDimTexels:{int:ee},uEps:fe.eps},output:l,rect:{x:0,y:0,width:2*ee,height:i},work:20}),await this.attend(l,0,l,ee,h,2*ee,f,i,s,!1),await this.mm(e.proj,f,c,i,{residual:n,gate:{mod:a,bias:e.modBias,seq:s,chunk:2}}),await this.rmsNorm(c,u,i,ee,{mod:m(3,4)}),await this.mm(e.w12,u,p,i),await this.run("tessera-conv-swiglu",{program:this.gpu.program(Gw),inputs:{uX:p,uK:e.kernel,uB:e.convBias},uniforms:{uSeq:{int:s},uPrefix:{int:tn},uGrid:{int:r},uHidden:{int:fe.hidden/4}},output:d,rect:{x:0,y:0,width:fe.hidden/4,height:i},work:20}),await this.mm(e.w3,d,n,i,{residual:c,gate:{mod:a,bias:e.modBias,seq:s,chunk:5}})}async encodeText(e,n){this.signal=n;let{width:i,tokens:s,positions:r}=this.clip,o=e.length,a=new Float32Array(o*i);for(let g=0;g<o;g++){let w=e[g];if(!(w>=0&&w<s.vocab))throw new Error(`Tessera: token ${w} is outside CLIP's vocabulary.`);for(let v=0;v<i;v++)a[g*i+v]=s.q[w*i+v]*s.scale[w]+r[g*i+v]}let u=this.upload("clip-x",a,o),c=this.tex("clip-x1",ee,o),h=this.tex("clip-h",ee,o),l=this.tex("clip-qkv",3*ee,o),f=this.tex("clip-att",ee,o),p=this.tex("clip-fc",this.clip.layers[0].fc1.N/4,o);for(let g of this.clip.layers)await this.layerNorm(u,g.ln1,h,o,this.clip.eps),await this.mm(g.q,h,l,o,{out0:0}),await this.mm(g.k,h,l,o,{out0:ee}),await this.mm(g.v,h,l,o,{out0:2*ee}),await this.attend(l,0,l,ee,l,2*ee,f,o,o,!0),await this.mm(g.out,f,c,o,{residual:u}),await this.layerNorm(c,g.ln2,h,o,this.clip.eps),await this.mm(g.fc1,h,p,o,{act:"quickGelu"}),await this.mm(g.fc2,p,u,o,{residual:c});await this.layerNorm(u,this.clip.final,h,o,this.clip.eps);let d=await this.gpu.read(h,{x:0,y:0,width:ee,height:o}),m=0;for(let g=1;g<o;g++)e[g]>e[m]&&(m=g);return{states:d,pooled:d.slice(m*i,(m+1)*i)}}async setText(e,n,i){this.signal=i;let s=fe.textLen,r=this.upload("text-states",e,s),o=this.tex("text-normed",ee,s);await this.rmsNorm(r,o,s,ee,{weight:this.den.textNorm});let a=this.tex("text-rows",ee,s);await this.mm(this.den.textProj,o,a,s);let u=this.upload("pooled",n,1),c=this.tex("pooled-normed",ee,1);await this.rmsNorm(u,c,1,ee,{weight:this.den.poolNorm});let h=this.tex("pooled-hidden",ee,1);await this.mm(this.den.pool1,c,h,1,{act:"silu"});let l=this.tex("cond",ee,1);await this.mm(this.den.pool3,h,l,1),this.text={rows:a,cond:await this.gpu.read(l,{x:0,y:0,width:ee,height:1})}}async denoise(e,n,i,s,r,o){if(!this.text)throw new Error("Tessera: no prompt was set (setText).");let a=this.maxBatch;if(a<1)throw new Error(`Tessera: this GPU's textures (${this.gpu.limits.maxTextureSize} rows) can't hold one canvas's ${bt} token rows.`);if(s<=a)return this.denoiseBatch(e,n,i,s,r,o);let u=new Float32Array(s*mt*fe.vocab);for(let c=0;c<s;c+=a){let h=Math.min(s,c+a),l=await this.denoiseBatch(e.subarray(c*mt,h*mt),n.subarray(c,h),i&&i.subarray(c*mt*fe.vocab,h*mt*fe.vocab),h-c,Math.max(0,Math.min(h,r)-c),o);u.set(l,c*mt*fe.vocab)}return u}async denoiseBatch(e,n,i,s,r,o){let a=this.text;this.signal=o;let u=this.den,c=new Float32Array(s*16),h=new Float32Array(s*Ut);for(let D=0;D<s;D++)c.set(J$(n[D]),D*16),h.set(D<r?a.cond:u.nullCond,D*Ut);let l=this.upload("ratio-in",c,s),f=this.tex("ratio-h",ee,s);await this.mm(u.ratio0,l,f,s,{act:"silu"});let p=this.upload("cond-mix",h,s),d=this.tex("g",ee,s);await this.mm(u.ratio2,f,d,s,{residual:p});let m=this.tex("mod",6*Ut/4,s);await this.mm(u.tBlock,d,m,s,{siluIn:!0});let g=this.tex("final-mod",2*Ut/4,s);await this.mm(u.finalMod,d,g,s,{siluIn:!0});let w=s*mt,v=this.tex("sc",ee,w);if(i){let D=this.upload("sc-in",i,w);await this.mm(u.scProj,D,v,w)}else this.gpu.zero(v);let x=s*bt,k=this.upload("tokens",Float32Array.from(e),s),y=this.tex("xs",ee,x);await this.run("tessera-assemble",{program:this.gpu.program(jw),inputs:{uReg:u.registers,uText:a.rows,uNullText:u.nullText,uEmbed:u.embed,uPos:u.pos,uSc:v,uTok:k},uniforms:{uSeq:{int:bt},uRegisters:{int:fe.registers},uTextLen:{int:fe.textLen},uCount:{int:r},uMask:{int:fe.vocab},uPixels:{int:mt}},output:y,rect:{x:0,y:0,width:ee,height:x},work:3});for(let D of u.blocksIn)await this.block(D,y,x,bt,fe.grid,u.ropeIn,m);let b=s*Pt*Pt,S=fe.patch*fe.patch*Ut/4,$=this.tex("merged",S,b);await this.run("tessera-merge",{program:this.gpu.program(Ww),inputs:{uX:y},uniforms:{uSeq:{int:bt},uFrom:{int:tn},uGrid:{int:fe.grid},uDimTexels:{int:ee}},output:$,rect:{x:0,y:0,width:S,height:b}});let T=this.tex("merged-normed",S,b);await this.rmsNorm($,T,b,S,{weight:u.downNorm});let O=this.tex("down",ee,b);await this.mm(u.down,T,O,b);let L=s*Gn,_=this.tex("core",ee,L);await this.run("tessera-join",{program:this.gpu.program(Hw),inputs:{uPre:y,uImg:O},uniforms:{uSeq:{int:Gn},uPreSeq:{int:bt},uPrefix:{int:tn},uN:{int:Pt*Pt}},output:_,rect:{x:0,y:0,width:ee,height:L}});for(let D of u.blocksCore)await this.block(D,_,L,Gn,Pt,u.ropeCore,m);let E=this.tex("core-img",ee,b);await this.takeRows(_,E,b,Gn,tn,Pt*Pt);let C=this.tex("up",S,b);await this.mm(u.up,E,C,b);let F=this.tex("xs-next",ee,x);await this.run("tessera-unmerge",{program:this.gpu.program(Qw),inputs:{uCore:_,uSkip:y,uUp:C},uniforms:{uSeq:{int:bt},uCoreSeq:{int:Gn},uPrefix:{int:tn},uGrid:{int:fe.grid},uDimTexels:{int:ee}},output:F,rect:{x:0,y:0,width:ee,height:x}}),this.work.set("xs",F),this.work.set("xs-next",y),y=F;for(let D of u.blocksOut)await this.block(D,y,x,bt,fe.grid,u.ropeIn,m);let R=this.tex("img",ee,w);await this.takeRows(y,R,w,bt,tn,mt);let N=this.tex("img-normed",ee,w);await this.rmsNorm(R,N,w,ee,{mod:{mod:g,seq:mt,shift:0,scale:1}});let P=this.tex("logits",fe.vocab/4,w);return await this.mm(u.head,N,P,w),this.gpu.read(P,{x:0,y:0,width:fe.vocab/4,height:w})}async takeRows(e,n,i,s,r,o){await this.run("tessera-take",{program:this.gpu.program(Uw),inputs:{uX:e},uniforms:{uSeq:{int:s},uFrom:{int:r},uN:{int:o}},output:n,rect:{x:0,y:0,width:ee,height:i}})}};var tx={steps:16,guidanceScale:3,choiceTemperature:2,certainty:.9};function eS(t){let e=t>>>0;return()=>{e=e+1831565813>>>0;let n=e;return n=Math.imul(n^n>>>15,n|1),n^=n+Math.imul(n^n>>>7,n|61),((n^n>>>14)>>>0)/4294967296}}function nx(t,e){let n=t.length>24?[...t.slice(0,23),e]:[...t];for(;n.length<24;)n.push(e);return n}function tS(t,e){return t===e-1?0:Math.floor(256*Math.cos(Math.PI/2*((t+1)/e)))}function nS(t,e,n,i){let s=[];for(let r=0;r<256;r++){if(!t[r])continue;let o=e[r]>=i;if(!o){let a=Math.floor(r/16),u=r%16,c=-1/0;for(let h=Math.max(a-1,0);h<=Math.min(a+1,15);h++)for(let l=Math.max(u-1,0);l<=Math.min(u+1,15);l++){let f=h*16+l;t[f]&&e[f]<i&&(c=Math.max(c,n[f]))}o=n[r]>=c}s.push([n[r]+(o?1e4:0),r])}return s.sort((r,o)=>o[0]-r[0]),s.map(([,r])=>r)}async function ix(t,e,n,i,s){let{steps:r,guidanceScale:o,choiceTemperature:a,certainty:u}=n,c=eS(n.seed),h=e*2,l=Array.from({length:e},()=>new Int32Array(256).fill(512)),f=Array.from({length:e},()=>new Uint8Array(256).fill(1)),p=new Float32Array(h*256*512),d=new Float32Array(256*512),m=new Int32Array(256),g=new Float32Array(256),w=new Float32Array(256);for(let v=0;v<r;v++){i?.throwIfAborted();let x=(v+1)/r,k=new Int32Array(h*256),y=new Float32Array(h);for(let S=0;S<e;S++){let $=0;for(let T=0;T<256;T++)k[S*256+T]=l[S][T],k[(S+e)*256+T]=l[S][T],$+=f[S][T];y[S]=y[S+e]=$/256}let b=await t(k,y,v===0?null:p,h,e);i?.throwIfAborted();for(let S=0;S<e;S++){let $=S*256*512,T=(S+e)*256*512;for(let _=0;_<256;_++){let E=_*512,C=-1/0;for(let P=0;P<512;P++){let D=b[T+E+P],M=D+o*(b[$+E+P]-D);if(!Number.isFinite(M))throw new Error("The model returned a non-finite value: this device's GPU may not run it correctly");d[E+P]=M,M>C&&(C=M)}let F=0;for(let P=0;P<512;P++){let D=Math.exp(d[E+P]-C);d[E+P]=D,F+=D}let R=c()*F,N=511;for(let P=0;P<512;P++)if(R-=d[E+P],R<=0){N=P;break}for(let P=0;P<512;P++)d[E+P]=d[E+P]/F;m[_]=N,g[_]=d[E+N]}let O=0;for(let _=0;_<256;_++)O+=f[S][_];let L=Math.min(Math.max(O-tS(v,r),1),O);for(let _=0;_<256;_++){let E=Math.min(Math.max(c(),1e-10),.9999999999);w[_]=Math.log(Math.max(g[_],1e-12))+a*(1-x)*-Math.log(-Math.log(E))}for(let _ of nS(f[S],g,w,u).slice(0,L))l[S][_]=m[_],f[S][_]=0;p.set(d,$),p.set(d,T)}s?.(v,l)}return l}function sx(t,e){let n=new Uint8Array(1024);for(let i=0;i<256;i++)n.set(e[t[i]]??[0,0,0,0],i*4);return n}var ox=.8,nn=null,ax=Promise.resolve(),kf=new Map,Qa=new Map,sS=0;function ux(t,e,n,i,s){s.throwIfAborted();let r=++sS;return new Promise((o,a)=>{let u=()=>{Qa.delete(r)&&a(s.reason)};Qa.set(r,{resolve:()=>(s.removeEventListener("abort",u),o()),reject:c=>(s.removeEventListener("abort",u),a(c))}),s.addEventListener("abort",u,{once:!0}),t.post({type:"image-claim",id:e,claim:r,model:n,bytes:i})})}function cx(t,e){if(t.type==="image-stop"){kf.get(t.id)?.abort();return}if(t.type==="image-claimed"){let i=Qa.get(t.id);Qa.delete(t.id),t.refused===void 0?i?.resolve():i?.reject(new Error(`Tessera's memory claim was refused: ${t.refused}`));return}let n=new AbortController;kf.set(t.id,n),ax=ax.then(async()=>{try{if(t.type==="image-load"){let i=await fx(t.model,t.id,e,n.signal);e.post({type:"image-ready",id:t.id,model:i.model,engine:i.engine,weightBytes:i.tessera.bytes.weights,selftest:lx})}else t.type==="image-generate"?await cS(t,e,n.signal):t.type==="image-unload"&&(nn?.model===t.model&&await hx(e),e.post({type:"image-unloaded",id:t.id}))}catch(i){e.post({type:"image-error",id:t.id,message:i instanceof Error?i.message:String(i)})}finally{kf.delete(t.id)}})}var lx=0;function hx(t){return rS(()=>{let e=nn;return nn=null,e},e=>{e.tessera.dispose(),e.gpu.dispose()},t.collect)}function rS(t,e,n){let i=t();return i===null?Promise.resolve():(e(i),i=null,n())}async function oS(t,e,n){let s=await Pn(t)??await Ls(t,r=>e(r),n);return e(s.size),new Uint8Array(await s.arrayBuffer())}var _f={prepare:aS,gpu:t=>t==="webgpu"?Yn.create():Promise.resolve(new Xn(new OffscreenCanvas(1,1))),model:t=>new Ha(t)};async function aS(t,e,n){let i=Object.values(t.files),s=i.reduce((y,b)=>y+b.bytes,0),r=(await Promise.all(i.map(y=>Pn(y)))).every(Boolean),o=new Map,a=y=>b=>{o.set(y,b);let S=0;for(let $ of o.values())S+=$;e(Math.min(S/s,1),r)},[u,c,h,l,f]=await Promise.all([t.files.denoiser,t.files.textEncoder,t.files.tokenizer,t.files.palette,t.files.selftest].map(y=>oS(y,a(y),n)));n.throwIfAborted();let p=new TextDecoder,d=new la(JSON.parse(p.decode(h)),{clean_up_tokenization_spaces:!1}),m=d.token_to_id("<|endoftext|>");if(m==null)throw new Error("Tessera's tokenizer has no <|endoftext|> token.");let g=JSON.parse(p.decode(l)).palette_rgba;if(g.length!==512)throw new Error(`Tessera's palette has ${g.length} colors, not ${512}.`);let w=JSON.parse(p.decode(f)),v=Yw(u),x=Jw(c),k=ex(v,x);return{weights:v,clip:x,weightBytes:k.denoiser+k.text,tokenize:y=>nx(y===""?[]:d.encode(y,{add_special_tokens:!0}).ids,m),palette:g,selftest:w,cached:r}}async function fx(t,e,n,i){if(nn?.model===t)return nn;if(!qw(t))throw new Error(`${t} isn't an image model webgllm runs.`);nn&&await hx(n);let s=!1,r=(u,c)=>n.post({type:"image-progress",id:e,model:t,phase:u,progress:c,cached:s}),o=await _f.prepare(Pw[t],(u,c)=>{s=c,r("download",u*(s?.5:.9))},i);i.throwIfAborted(),s=o.cached,r("load",s?.6:.92);let a=[];for(let u of n.webgpu()?["webgpu","webgl"]:["webgl"]){i.throwIfAborted();let c=null,h=null;try{if(c=await _f.gpu(u),!c){a.push("WebGPU: no adapter");continue}h=_f.model(c);let l=o.weightBytes+h.workBytesFor(1);await ux(n,e,t,l,i),await h.load(o.weights,o.clip,i),r("load",s?.8:.96);let f=await uS(h,o.selftest,i);if(f<ox)throw new Error(`its self-test matched ${(f*100).toFixed(1)}% of pixels (at least ${ox*100}% needed)`);return lx=f,nn={model:t,claimed:l,weightBytes:o.weightBytes,gpu:c,tessera:h,engine:u,tokenize:o.tokenize,palette:o.palette},r("load",1),nn}catch(l){if(h?.dispose(),c?.dispose(),i.aborted)throw l;a.push(`${u==="webgpu"?"WebGPU":"WebGL 2"}: ${l instanceof Error?l.message:String(l)}`)}}throw new Error(`Tessera couldn't run on this GPU (${a.join("; ")}).`)}async function uS(t,e,n){let i=await t.encodeText(e.ids,n);await t.setText(i.states,i.pooled,n);let s=await t.denoise(new Int32Array(256).fill(512),new Float32Array([1]),null,1,1,n),r=0;for(let o=0;o<256;o++){let a=0;for(let u=1;u<512;u++)s[o*512+u]>s[o*512+a]&&(a=u);a===e.argmax[o]&&r++}return r/256}async function cS(t,e,n){let i=nn?.model===t.model?nn:await fx(t.model,t.id,e,n),{tessera:s}=i,r=i.weightBytes+s.workBytesFor(2*t.n);r>i.claimed&&(await ux(e,t.id,i.model,r,n),i.claimed=r);let o=performance.now(),a=await s.encodeText(i.tokenize(t.prompt),n);await s.setText(a.states,a.pooled,n);let u=performance.now()-o,c=await ix((f,p,d,m,g)=>s.denoise(f,p,d,m,g,n),t.n,{...tx,steps:t.steps,guidanceScale:t.guidanceScale,seed:t.seed},n,f=>e.post({type:"image-step",id:t.id,step:f+1,steps:t.steps})),h=[];for(let f of c){let p=sx(f,i.palette);h.push({rgba:p,...t.png&&{png:await Nw(p,16,16,t.scale)}})}let l=performance.now()-o-u;e.post({type:"image-done",id:t.id,images:h,timings:{textMs:u,drawMs:l},workBytes:s.bytes.work},h.flatMap(f=>[f.rgba.buffer,...f.png?[f.png.buffer]:[]]))}function px(t){let e=t??{},n=typeof e.image_processor=="object"&&e.image_processor!==null?e.image_processor:e,i=n.size??{},s=(u,c)=>{if(typeof u!="number"||!(u>0))throw new Error(`The image processor's config has no ${c}.`);return u},r=(u,c)=>{if(!Array.isArray(u)||u.length!==3||!u.every(h=>typeof h=="number"))throw new Error(`The image processor's config has no ${c}.`);return u},o=r(n.image_mean,"image_mean"),a=r(n.image_std,"image_std");if(n.encoder_patch_size!==void 0){let u=s(n.encoder_patch_size,"encoder_patch_size"),c=s(n.downsample_factor,"downsample_factor"),h=(u*c)**2,l=n.do_image_splitting!==!1,f=l?s(n.min_tiles,"min_tiles"):1,p=l?s(n.max_tiles,"max_tiles"):1;if(f>p)throw new Error("The image processor's min_tiles is past its max_tiles.");return{patchSize:u,mergeSize:c,temporalPatchSize:1,minPixels:s(n.min_image_tokens,"min_image_tokens")*h,maxPixels:s(n.max_image_tokens,"max_image_tokens")*h,mean:o,std:a,layout:"channel-last",...p>1&&{tiles:{size:s(n.tile_size,"tile_size"),min:f,max:p,tolerance:s(n.max_pixels_tolerance??1,"max_pixels_tolerance"),thumbnail:n.use_thumbnail!==!1}}}}return{patchSize:s(n.patch_size,"patch_size"),mergeSize:s(n.merge_size,"merge_size"),temporalPatchSize:s(n.temporal_patch_size,"temporal_patch_size"),minPixels:s(n.min_pixels??i.shortest_edge,"min_pixels"),maxPixels:s(n.max_pixels??i.longest_edge,"max_pixels"),mean:o,std:a,layout:"channel-first"}}function lS(t,e,n,i,s){if(t<n||e<n){let a=Math.max(n/t,n/e);t=Math.round(t*a),e=Math.round(e*a)}if(Math.max(t,e)/Math.min(t,e)>200)throw new RangeError("An image's longer side must be under 200 times its shorter side.");let r=Math.round(t/n)*n,o=Math.round(e/n)*n;if(r*o>s){let a=Math.sqrt(t*e/s);r=Math.max(n,Math.floor(t/a/n)*n),o=Math.max(n,Math.floor(e/a/n)*n)}else if(r*o<i){let a=Math.sqrt(i/(t*e));r=Math.ceil(t*a/n)*n,o=Math.ceil(e*a/n)*n}for(;r*o>s&&(r>n||o>n);)r>=o&&r>n?r-=n:o-=n;return{height:r,width:o}}function hS(t,e){let n=t==="low"?256:t==="high"?1024:640,i=Math.min(e.maxPixels,n*n);return{minPixels:Math.min(e.minPixels,i),maxPixels:i}}function fS(t,e,n){let i=n.patchSize*n.mergeSize,s=a=>Math.round(a/i)*i,r=Math.max(i,s(t)),o=Math.max(i,s(e));if(r*o>n.maxPixels){let a=Math.sqrt(t*e/n.maxPixels);r=Math.max(i,Math.floor(t/a/i)*i),o=Math.max(i,Math.floor(e/a/i)*i)}else if(r*o<n.minPixels){let a=Math.sqrt(n.minPixels/(t*e));r=Math.ceil(t*a/i)*i,o=Math.ceil(e*a/i)*i}return{height:r,width:o}}function pS(t,e,n){let i=[];for(let u=1;u<=n.max;u++)for(let c=1;c<=n.max;c++)u*c>=n.min&&u*c<=n.max&&i.push([u,c]);i.sort((u,c)=>u[0]*u[1]-c[0]*c[1]||u[0]-c[0]);let s=e/t,r=e*t,o=[1,1],a=1/0;for(let u of i){let c=Math.abs(s-u[0]/u[1]);c<a?(a=c,o=u):c===a&&r>.5*n.size*n.size*u[0]*u[1]&&(o=u)}return{cols:o[0],rows:o[1]}}function dx(t,e,n,i,s){let r=i.patchSize*i.mergeSize;if(i.layout==="channel-first"){let d=hS(n,i),m=Math.min(d.maxPixels,s*i.patchSize*i.patchSize);return[lS(t,e,r,Math.min(d.minPixels,m),m)]}if(Math.max(t,e)/Math.min(t,e)>200)throw new RangeError("An image's longer side must be under 200 times its shorter side.");let o=fS(t,e,i),{tiles:a}=i,u=d=>Math.max(i.patchSize,Math.round(d/r)*r),c=a&&u(t)*u(e)>i.maxPixels*a.tolerance;if(!a||!c||n==="low")return[o];let{cols:h,rows:l}=pS(t,e,a);if(h*l===1)return[{height:a.size,width:a.size}];let f=[],p={height:l*a.size,width:h*a.size};for(let d=0;d<l;d++)for(let m=0;m<h;m++)f.push({height:a.size,width:a.size,from:{...p,x:m*a.size,y:d*a.size},place:{row:d+1,col:m+1}});return a.thumbnail&&f.push({...o,place:"thumbnail"}),f}function Va(t,e,n){let i=n*n,s=Math.floor(t/i),r=t%i,o=e/n;return{row:Math.floor(s/o)*n+Math.floor(r/n),col:s%o*n+r%n}}function mx(t,e,n,i){let s=i.patchSize,r=i.mergeSize,o=i.temporalPatchSize;if(e%(s*r)||n%(s*r))throw new RangeError(`A ${n}\xD7${e} image isn't in whole ${s*r}-pixel blocks.`);let a=e/s,u=n/s,c=a*u,h=3*o*s*s,l=new Float32Array(c*h),f=i.layout==="channel-last";if(f&&o!==1)throw new RangeError("Patches ordered y, x, channel have one frame.");let p=i.std.map(m=>1/(255*m)),d=i.mean.map((m,g)=>m/i.std[g]);for(let m=0;m<c;m++){let{row:g,col:w}=Va(m,u,r),v=m*h;for(let x=0;x<3;x++)for(let k=0;k<s;k++){let y=((g*s+k)*n+w*s)*4+x;for(let b=0;b<s;b++){let S=t[y+4*b]*p[x]-d[x];if(f)l[v+(k*s+b)*3+x]=S;else for(let $=0;$<o;$++)l[v+((x*o+$)*s+k)*s+b]=S}}}return{pixels:l,gridH:a,gridW:u}}var dS=t=>t.views.reduce((e,n)=>e+n.height*n.width,0);function gx(t,e){if(!t.pixels)throw new Error("An image's pixels were dropped before it was encoded.");let{rgba:n,height:i,width:s}=t.pixels;return mx(n,i,s,e)}function wx(t){let e=[];for(let n of t)if(typeof n.content!="string")for(let i of n.content)i.type==="image"&&e.push({url:i.image,...i.detail&&{detail:i.detail}});return e}function xx(t,e,n){let i=2166136261,s=2538058380^e^n<<16;for(let r=0;r<t.length;r++)i=Math.imul(i^t[r],16777619),s=Math.imul(s^t[r],1540483477),s^=s>>>15;return-(1+(i>>>0)*2**20+(s>>>0&1048575))}var $f="@@webgllm-literal-placeholder@@";function Sf(t,e){return typeof t=="string"?e(t):Array.isArray(t)?t.map(n=>Sf(n,e)):t&&typeof t=="object"?Object.fromEntries(Object.entries(t).map(([n,i])=>[n,Sf(i,e)])):t}function vx(t,e,n){let i=n(Sf(t,o=>o.split(e).join($f))),s=[],r=0;for(;;){let o=i.indexOf(e,r),a=i.indexOf($f,r);if(o<0&&a<0)return s;let u=a<0||o>=0&&o<a;s.push(u),r=u?o+e.length:a+$f.length}}function yx(t,e,n){let i=new Set,s=0;for(let r=0;r<t.length;r++){if(t[r]!==e.pad)continue;let o=n?n[s]===!0:!0;s++,o&&(e.kind==="bare"||t[r-1]===e.start&&t[r+1]===e.end)&&i.add(r)}return i}function bx(t,e,n){return yx(t,e,n).size}function kx(t,e){let n=dS(t);return e.kind==="wrapped"?n:n+2+t.views.filter(i=>i.place).length}function _x(t,e,n,i){let s=yx(t,e,i),r=[],o=[],a=[],u=h=>{r.push(h),o.push(h)},c=0;for(let h=0;h<t.length;h++){if(!s.has(h)){u(t[h]);continue}let l=n[c++];if(!l)throw new Error("The prompt has more image slots than images.");e.kind==="bare"&&u(e.start);for(let f of l.views){e.kind==="bare"&&f.place&&u(f.place==="thumbnail"?e.thumbnail:e.tile(f.place.row,f.place.col)),a.push(r.length);for(let p=0;p<f.height*f.width;p++)r.push(e.pad),o.push(l.key)}e.kind==="bare"&&u(e.end)}if(c!==n.length)throw new Error(`The prompt has ${c} image slots for ${n.length} images.`);return{tokens:r,keys:o,starts:a}}async function $x(t,e){try{let n=await fetch(t,e?{signal:e}:{});if(!n.ok)throw new Error(`HTTP ${n.status}`);return await n.blob()}catch(n){throw e?.aborted?e.reason:new Error(`Couldn't fetch an image (${n instanceof Error?n.message:String(n)}).`)}}async function Sx(t,e,n,i,s,r){let o;try{o=await createImageBitmap(t)}catch{throw new Error("An image couldn't be decoded: give a PNG, JPEG, WebP or GIF.")}try{r?.throwIfAborted();let a=n.patchSize*n.mergeSize,u=dx(o.height,o.width,e,n,i),c=u.map(f=>({height:f.height/a,width:f.width/a,...f.place&&{place:f.place},pixels:null,features:null}));s({views:c});for(let[f,p]of u.entries()){r?.throwIfAborted();let m=new OffscreenCanvas(p.width,p.height).getContext("2d",{willReadFrequently:!0});if(!m)throw new Error("No 2D canvas to resize an image on.");m.fillStyle="#fff",m.fillRect(0,0,p.width,p.height),m.imageSmoothingEnabled=!0,m.imageSmoothingQuality="high",p.from?m.drawImage(o,-p.from.x,-p.from.y,p.from.width,p.from.height):m.drawImage(o,0,0,p.width,p.height),c[f].pixels={rgba:m.getImageData(0,0,p.width,p.height).data,height:p.height,width:p.width}}let h=new Uint8Array(await t.arrayBuffer()),l=u[0];return{key:xx(h,l.height*u.length,l.width),views:c}}finally{o.close()}}var Xa=class t{size;byContent=new Map;byUrl=new Map;constructor(e=8){this.size=e}getUrl(e){let n=this.byUrl.get(t.urlId(e));return n===void 0?void 0:this.get(n)}get(e){let n=this.byContent.get(e);return n&&(this.byContent.delete(e),this.byContent.set(e,n)),n}set(e,n,i){for(this.byContent.delete(n),this.byContent.set(n,i),e.url.startsWith("data:")&&this.byUrl.set(t.urlId(e),n);this.byContent.size>this.size;)this.byContent.delete(this.byContent.keys().next().value);for(let[s,r]of this.byUrl)this.byContent.has(r)||this.byUrl.delete(s)}clear(){this.byContent.clear(),this.byUrl.clear()}static urlId(e){return`${e.detail??"auto"}|${e.url}`}};async function Ax(t,e){return`${e??"auto"}|${xx(new Uint8Array(await t.arrayBuffer()),0,0)}`}var mS=`
vec4 geluTanh(vec4 x) {
  vec4 inner = clamp(0.7978845608028654 * (x + 0.044715 * x * x * x), -15.0, 15.0);
  return 0.5 * x * (1.0 + tanh(inner));
}
/* erf by Abramowitz and Stegun 7.1.26 (error below 1.5e-7). */
vec4 erf4(vec4 x) {
  vec4 a = abs(x);
  vec4 t = 1.0 / (1.0 + 0.3275911 * a);
  vec4 y = 1.0 - (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t * exp(-a * a);
  return sign(x) * y;
}
vec4 geluErf(vec4 x) { return 0.5 * x * (1.0 + erf4(x * 0.7071067811865476)); }`;function Ex(t){let e=s=>t.group?`texelFetch(uA, ivec2((${s}) % uInTexels, m * uGroup + (${s}) / uInTexels), 0)`:`texelFetch(uA, ivec2(${s}, m), 0)`,n=`
float row(uvec4 q, vec4 e[4], vec4 d[4]) {
  float s = 0.0;
  for (int w = 0; w < 4; w++) {
    uint word = q[w];
    vec4 lo = vec4((uvec4(word) >> uvec4(0u, 8u, 16u, 24u)) & 15u);
    vec4 hi = vec4((uvec4(word) >> uvec4(4u, 12u, 20u, 28u)) & 15u);
    s += dot(lo, e[w]) + dot(hi, d[w]);
  }
  return s;
}
vec4 block(int b, int g, int m, out float sum) {
  // Elements 8w + 0, 2, 4, 6 (e) and 8w + 1, 3, 5, 7 (d) of the block.
  vec4 e[4];
  vec4 d[4];
  sum = 0.0;
  for (int w = 0; w < 4; w++) {
    int k0 = 8 * b + 2 * w;
    vec4 a0 = ${e("k0")};
    vec4 a1 = ${e("k0 + 1")};
    e[w] = vec4(a0.x, a0.z, a1.x, a1.z);
    d[w] = vec4(a0.y, a0.w, a1.y, a1.w);
    sum += dot(a0 + a1, vec4(1.0));
  }
  return vec4(
    row(texelFetch(uW, ivec2(b, 4 * g), 0), e, d),
    row(texelFetch(uW, ivec2(b, 4 * g + 1), 0), e, d),
    row(texelFetch(uW, ivec2(b, 4 * g + 2), 0), e, d),
    row(texelFetch(uW, ivec2(b, 4 * g + 3), 0), e, d)
  );
}`,i=`
float row(uvec4 q0, uvec4 q1, vec4 a[8]) {
  float s = 0.0;
  for (int w = 0; w < 4; w++) {
    s += dot(vec4((uvec4(q0[w]) >> uvec4(0u, 8u, 16u, 24u)) & 255u), a[w]);
    s += dot(vec4((uvec4(q1[w]) >> uvec4(0u, 8u, 16u, 24u)) & 255u), a[4 + w]);
  }
  return s;
}
vec4 block(int b, int g, int m, out float sum) {
  vec4 a[8];
  sum = 0.0;
  for (int w = 0; w < 8; w++) {
    a[w] = ${e("8 * b + w")};
    sum += dot(a[w], vec4(1.0));
  }
  return vec4(
    row(texelFetch(uW, ivec2(2 * b, 4 * g), 0), texelFetch(uW, ivec2(2 * b + 1, 4 * g), 0), a),
    row(texelFetch(uW, ivec2(2 * b, 4 * g + 1), 0), texelFetch(uW, ivec2(2 * b + 1, 4 * g + 1), 0), a),
    row(texelFetch(uW, ivec2(2 * b, 4 * g + 2), 0), texelFetch(uW, ivec2(2 * b + 1, 4 * g + 2), 0), a),
    row(texelFetch(uW, ivec2(2 * b, 4 * g + 3), 0), texelFetch(uW, ivec2(2 * b + 1, 4 * g + 3), 0), a)
  );
}`;return`${j}
uniform sampler2D uA;
uniform usampler2D uW;
uniform sampler2D uS;
${t.zeros?"uniform usampler2D uZ;":""}
uniform sampler2D uBias;
${t.residual?"uniform sampler2D uR;":""}
uniform int uBlocks;
${t.group?`uniform int uInTexels;
uniform int uGroup;`:""}
out vec4 o;
${mS}
${t.bits===4?n:i}
void main() {
  int g = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 acc = vec4(0.0);
  for (int b = 0; b < uBlocks; b++) {
    float sum;
    vec4 q = block(b, g, m, sum);
    vec4 s = texelFetch(uS, ivec2(b, g), 0);
    ${t.zeros?"vec4 z = vec4(texelFetch(uZ, ivec2(b, g), 0));":`vec4 z = vec4(${t.bits===4?"8.0":"128.0"});`}
    acc += s * (q - z * sum);
  }
  vec4 x = acc + texelFetch(uBias, ivec2(g, 0), 0);
  ${t.act==="tanh"?"x = geluTanh(x);":t.act==="erf"?"x = geluErf(x);":""}
  ${t.residual?"x += texelFetch(uR, ivec2(g, m), 0);":""}
  o = x;
}`}var Tx=`${j}
uniform sampler2D uX;
uniform sampler2D uW;
uniform sampler2D uB;
uniform int uTexels;
uniform float uEps;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 s = vec4(0.0);
  for (int i = 0; i < uTexels; i++) s += texelFetch(uX, ivec2(i, m), 0);
  float mean = dot(s, vec4(1.0)) / float(4 * uTexels);
  vec4 v = vec4(0.0);
  for (int i = 0; i < uTexels; i++) {
    vec4 c = texelFetch(uX, ivec2(i, m), 0) - mean;
    v += c * c;
  }
  float inv = inversesqrt(dot(v, vec4(1.0)) / float(4 * uTexels) + uEps);
  o = (texelFetch(uX, ivec2(x, m), 0) - mean) * inv * texelFetch(uW, ivec2(x, 0), 0) + texelFetch(uB, ivec2(x, 0), 0);
}`,Mx=`${j}
uniform sampler2D uX;
uniform sampler2D uW;
uniform int uTexels;
uniform float uEps;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  vec4 v = vec4(0.0);
  for (int i = 0; i < uTexels; i++) {
    vec4 c = texelFetch(uX, ivec2(i, m), 0);
    v += c * c;
  }
  float inv = inversesqrt(dot(v, vec4(1.0)) / float(4 * uTexels) + uEps);
  o = texelFetch(uX, ivec2(x, m), 0) * inv * texelFetch(uW, ivec2(x, 0), 0);
}`;function Fx(t){let e=t.head/2;if(t.rope&&t.head%2)throw new Error("RoPE rotates heads of a whole number of texel pairs.");return`${j}
uniform sampler2D uQKV;
${t.rope?"uniform sampler2D uCS;":""}
${t.norm?`uniform sampler2D uQW;
uniform sampler2D uKW;
uniform float uEps;`:""}
uniform int uQ;
uniform float uScale;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  bool isQ = x < uQ;
  int t = (isQ ? x : x - uQ) % ${t.head};
  int base = x - t;
  vec4 v = texelFetch(uQKV, ivec2(x, m), 0);
  ${t.rope?`bool first = t < ${e};
  int tp = first ? t + ${e} : t - ${e};
  int f = first ? t : tp;
  vec4 p = texelFetch(uQKV, ivec2(base + tp, m), 0);`:""}
  ${t.norm?`vec4 ss = vec4(0.0);
  for (int i = 0; i < ${t.head}; i++) {
    vec4 c = texelFetch(uQKV, ivec2(base + i, m), 0);
    ss += c * c;
  }
  float inv = inversesqrt(dot(ss, vec4(1.0)) / float(${4*t.head}) + uEps);
  v *= inv * (isQ ? texelFetch(uQW, ivec2(t, 0), 0) : texelFetch(uKW, ivec2(t, 0), 0));
  ${t.rope?"p *= inv * (isQ ? texelFetch(uQW, ivec2(tp, 0), 0) : texelFetch(uKW, ivec2(tp, 0), 0));":""}`:""}
  ${t.rope?`vec4 c = texelFetch(uCS, ivec2(f, m), 0);
  vec4 s = texelFetch(uCS, ivec2(${e} + f, m), 0);
  v = first ? v * c - p * s : v * c + p * s;`:""}
  o = isQ ? v * uScale : v;
}`}function Rx(t){return`${j}
uniform sampler2D uQK;
uniform int uTexels;
uniform int uRows;
uniform int uQ0;
uniform int uKeys;
uniform int uRep;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int y = int(gl_FragCoord.y);
  int h = y / uRows;
  int q = uQ0 + y - h * uRows;
  int kb = uTexels + (h / uRep) * ${t};
  vec4 qv[${t}];
  for (int i = 0; i < ${t}; i++) qv[i] = texelFetch(uQK, ivec2(h * ${t} + i, q), 0);
  vec4 r;
  for (int c = 0; c < 4; c++) {
    int key = 4 * x + c;
    float s = -1e30;
    if (key < uKeys) {
      s = 0.0;
      for (int i = 0; i < ${t}; i++) s += dot(qv[i], texelFetch(uQK, ivec2(kb + i, key), 0));
    }
    r[c] = s;
  }
  o = r;
}`}var Cx=`${j}
uniform sampler2D uS;
uniform int uWidth;
out vec4 o;
void main() {
  int y = int(gl_FragCoord.y);
  vec4 mx = vec4(-1e30);
  for (int x = 0; x < uWidth; x++) mx = max(mx, texelFetch(uS, ivec2(x, y), 0));
  float top = max(max(mx.x, mx.y), max(mx.z, mx.w));
  vec4 sum = vec4(0.0);
  for (int x = 0; x < uWidth; x++) sum += exp(texelFetch(uS, ivec2(x, y), 0) - top);
  o = vec4(top, 1.0 / dot(sum, vec4(1.0)), 0.0, 0.0);
}`;function Px(t){return`${j}
uniform sampler2D uS;
uniform sampler2D uStats;
uniform sampler2D uQKV;
uniform int uWidth;
uniform int uRows;
uniform int uQ0;
uniform int uKeys;
uniform int uVBase;
uniform int uRep;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int q = int(gl_FragCoord.y);
  int h = x / ${t};
  int y = h * uRows + q - uQ0;
  int vx = uVBase + (h / uRep) * ${t} + x % ${t};
  vec4 st = texelFetch(uStats, ivec2(0, y), 0);
  vec4 acc = vec4(0.0);
  for (int kx = 0; kx < uWidth; kx++) {
    vec4 p = exp(texelFetch(uS, ivec2(kx, y), 0) - st.x);
    int key = 4 * kx;
    for (int c = 0; c < 4; c++)
      if (key + c < uKeys) acc += p[c] * texelFetch(uQKV, ivec2(vx, key + c), 0);
  }
  o = acc * st.y;
}`}var qx=`${j}
uniform sampler2D uX;
uniform sampler2D uK;
uniform int uTexels;
uniform int uGridH;
uniform int uGridW;
uniform int uMerge;
out vec4 o;
void main() {
  int x = int(gl_FragCoord.x);
  int m = int(gl_FragCoord.y);
  int per = uMerge * uMerge;
  int blocksW = uGridW / uMerge;
  int blk = m / per;
  int inner = m - blk * per;
  int row = (blk / blocksW) * uMerge + inner / uMerge;
  int col = (blk % blocksW) * uMerge + inner % uMerge;
  vec4 acc = vec4(0.0);
  for (int ky = 0; ky < 3; ky++) {
    int r = row + ky - 1;
    if (r < 0 || r >= uGridH) continue;
    for (int kx = 0; kx < 3; kx++) {
      int c = col + kx - 1;
      if (c < 0 || c >= uGridW) continue;
      int p = ((r / uMerge) * blocksW + c / uMerge) * per + (r % uMerge) * uMerge + c % uMerge;
      acc += texelFetch(uK, ivec2(x, ky * 3 + kx), 0) * texelFetch(uX, ivec2(x, p), 0) * texelFetch(uX, ivec2(2 * uTexels + x, p), 0);
    }
  }
  o = acc * texelFetch(uX, ivec2(uTexels + x, m), 0);
}`,Nx=`${j}
uniform sampler2D uX;
uniform int uTexels;
out vec4 o;
void main() {
  ivec2 at = ivec2(gl_FragCoord.xy);
  vec4 g = texelFetch(uX, at, 0);
  o = g / (1.0 + exp(-g)) * texelFetch(uX, ivec2(at.x + uTexels, at.y), 0);
}`;var Af="The vision encoder's weights don't have its config's shapes.",jn=(t,e,n)=>t.N===e&&t.K===n,wS=32<<20;function Bx(t,e,n){let i=Math.ceil(e/4);return Math.max(1,Math.min(e,Math.floor(n/t.heads),Math.floor(wS/(i*16*t.heads))))}var kt=(t,e)=>t/4*e*16,Yi=t=>Cn(t)*8,Xi=t=>{let e=t.kvHeads*t.headDim;return{q:t.width,kv:e,qkv:t.width+2*e,qk:t.width+e}},ar=t=>t.mlp==="swiglu"?2*t.ffn:t.ffn;function xS(t,e,n){let i=(u,c)=>Cn(c)*(u*16*(e/4)+u/4*16+(n||e===4?u/4*4:0))+kt(u,1),s=kt(t.width,1),r=t.norm==="layer"?2*s:s,o=t.width,a=i(ar(t),o)+i(o,t.ffn);return{patch:i(o,t.patchValues)+(t.norm==="rms"?s:0),attention:2*r+a+i(Xi(t).qkv,o)+i(o,o)+(t.qkNorm?2*kt(t.headDim,1):0),conv:2*r+a+i(3*o,o)+i(o,o)+9*s,merger:2*s+i(t.mergerWidth,t.merge*t.merge*o)+i(t.outWidth,t.mergerWidth)}}function vS(t,e,n,i){let s=e*n,r=s/(t.merge*t.merge),o=t.width,{qkv:a,qk:u}=Xi(t),c=t.layers.includes("attention"),h=t.layers.includes("conv"),l=(d,m)=>d*m*16,f=Bx(t,s,i),p=t.mlp==="swiglu";return{stream:(t.rope?kt(t.headDim,s):0)+kt(o,s),spare:kt(o,s),projection:kt(t.patchValues,s)+(t.grid?kt(o,s):0),blocks:kt(o,s)+kt(Math.max(c?a:0,h?3*o:0),s)+(c?kt(u,s):0)+kt(o,s)+l(p?ar(t)/4:Yi(t.ffn),s)+(p?l(Yi(t.ffn),s):0),attention:c?l(Math.ceil(s/4),f*t.heads)+l(1,f*t.heads):0,merger:l(Yi(t.mergerWidth),r)+kt(t.outWidth,r)}}function Dx(t,e,n,i,s){let r=xS(t,e,n),o=i.map(([f,p])=>({count:f*p,...vS(t,f,p,s)})),a=f=>Math.max(0,...o.map(f)),u=new Map(o.map(f=>[f.count,f.spare])),c=o.reduce((f,p)=>f+p.stream,0)+[...u.values()].reduce((f,p)=>f+p,0),h=a(f=>f.blocks),l=Math.max(t.layers.includes("conv")?r.conv:0,t.layers.includes("attention")?r.attention+a(f=>f.attention):0);return c+Math.max(r.patch+a(f=>f.projection),h+l,h+r.merger+a(f=>f.merger))}function Ox(t,e,n){let i=[];for(let s=0;s<e;s++){if(n==="corners"){let f=s*(t-1)/Math.max(e-1,1),p=Math.floor(f),d=Math.min(p+1,t-1);i.push([[p,1-(f-p)],[d,f-p]]);continue}let r=t/e,o=n==="antialias"?Math.max(r,1):1,a=(s+.5)*r,u=Math.max(0,Math.floor(a-o+.5)),c=Math.min(t,Math.floor(a+o+.5)),h=[],l=0;for(let f=u;f<c;f++){let p=Math.max(0,1-Math.abs((f+.5-a)/o));h.push([f,p]),l+=p}l>0||(h.splice(0,h.length,[Math.min(t-1,Math.max(0,Math.floor(a))),1]),l=1),i.push(h.map(([f,p])=>[f,p/l]))}return i}function yS(t,e,n,i,s,r,o="corners"){let a=i*s,u=new Float32Array(a*n),c=Ox(e,i,o),h=Ox(e,s,o);for(let l=0;l<a;l++){let{row:f,col:p}=Va(l,s,r),d=l*n;for(let[m,g]of c[f])for(let[w,v]of h[p]){let x=g*v;if(!x)continue;let k=(m*e+w)*n;for(let y=0;y<n;y++)u[d+y]+=x*t[k+y]}}return u}function bS(t,e,n,i){let s=t.length,r=e*n,o=new Float32Array(r*4*s);for(let a=0;a<r;a++){let{row:u,col:c}=Va(a,n,i);for(let h=0;h<2*s;h++){let l=h<s?u*t[h]:c*t[h-s];o[a*4*s+h]=Math.cos(l),o[a*4*s+2*s+h]=Math.sin(l)}}return o}var Ya=class{gpu;config;patch;patchNorm=null;positions=null;invFreq=null;blocks=[];merger;weights=[];constructor(e){this.gpu=e}get maxPatches(){return this.gpu.limits.maxTextureSize}async load(e,n){for await(let s of e)n?.throwIfAborted(),s.kind==="config"?this.config=oi(s.config):s.kind==="patch"?this.takePatch(s):s.kind==="block"?this.blocks[s.index]=this.takeBlock(s,s.index):this.merger=this.takeMerger(s),await this.gpu.pace(1,!0);let i=this.config;if(!i||!this.patch||!this.merger||this.blocks.length!==i.layers.length||i.layers.some((s,r)=>!this.blocks[r]))throw new Error("The vision encoder's weights are incomplete.")}configured(){if(!this.config)throw new Error("The vision encoder's weights came before its config.");return this.config}takePatch(e){let n=this.configured();if(this.patch=this.linear(e.patch),this.positions=e.positions??null,this.invFreq=e.invFreq??null,this.patchNorm=e.norm?this.norm(e.norm):null,n.grid&&this.positions?.length!==n.grid*n.grid*n.width)throw new Error("The vision encoder's position table is missing.");if(n.rope&&this.invFreq?.length!==n.headDim/4)throw new Error("The vision encoder's RoPE frequencies are missing.");if(!jn(this.patch,n.width,n.patchValues))throw new Error(Af)}takeBlock(e,n){let i=this.configured();if(e.index!==n||e.value.type!==i.layers[n])throw new Error("The vision encoder's weights are incomplete.");let s=this.block(e.value);if(!(jn(s.fc1,ar(i),i.width)&&jn(s.fc2,i.width,i.ffn)&&(s.type==="attention"?jn(s.qkv,Xi(i).qkv,i.width)&&jn(s.proj,i.width,i.width)&&!!s.qNorm===i.qkNorm&&!!s.kNorm===i.qkNorm:jn(s.inProj,3*i.width,i.width)&&jn(s.outProj,i.width,i.width))))throw new Error(Af);return s}takeMerger(e){let n=this.configured(),i={norm:this.norm(e.norm),linear1:this.linear(e.linear1),linear2:this.linear(e.linear2)};if(i.linear1.K!==n.merge*n.merge*n.width||!jn(i.linear2,n.outWidth,i.linear1.N))throw new Error(Af);return i}get bytes(){return this.weights.reduce((e,n)=>e+n.bytes,0)}keep(e){return this.weights.push(e),e}vector(e){return this.keep(this.gpu.texture(q.RGBA32F,e.length/4,1,{format:q.RGBA,type:q.FLOAT,pixels:e}))}norm(e){return{weight:this.vector(e.weight),bias:e.bias?this.vector(e.bias):null}}block(e){let n={norm2:this.norm(e.norm2),fc1:this.linear(e.fc1),fc2:this.linear(e.fc2)};if(e.type==="conv"){let i=this.config.width;if(e.kernel.length!==i*9)throw new Error("The vision encoder's convolution isn't 3 \xD7 3 depthwise.");let s=new Float32Array(9*i);for(let o=0;o<i;o++)for(let a=0;a<9;a++)s[a*i+o]=e.kernel[o*9+a];let r=this.keep(this.gpu.texture(q.RGBA32F,i/4,9,{format:q.RGBA,type:q.FLOAT,pixels:s}));return{type:"conv",norm1:this.norm(e.norm1),inProj:this.linear(e.inProj),kernel:r,outProj:this.linear(e.outProj),...n}}return{type:"attention",norm1:this.norm(e.norm1),qkv:this.linear(e.qkv),qNorm:e.qNorm?this.vector(e.qNorm):null,kNorm:e.kNorm?this.vector(e.kNorm):null,proj:this.linear(e.proj),...n}}linear({m:e,bias:n}){let i=Cn(e.K),s=new Uint32Array(e.data.buffer,e.data.byteOffset,e.data.byteLength/4);return{N:e.N,K:e.K,bits:e.bits,quants:this.keep(this.gpu.texture(q.RGBA32UI,i*(e.bits/4),e.N,{format:q.RGBA_INTEGER,type:q.UNSIGNED_INT,pixels:s})),scales:this.keep(this.gpu.texture(q.RGBA32F,i,e.N/4,{format:q.RGBA,type:q.FLOAT,pixels:e.scales})),zeros:this.zeros(e,i),bias:this.vector(n??new Float32Array(e.N))}}zeros(e,n){let i=e.zeros??(e.bits===4?new Uint8Array(e.N*n).fill(8):null);return i&&this.keep(this.gpu.texture(q.RGBA8UI,n,e.N/4,{format:q.RGBA_INTEGER,type:q.UNSIGNED_BYTE,pixels:i}))}dispose(){this.drop(0),this.blocks=[]}drop(e){for(let n of this.weights.splice(e))this.gpu.delete(n)}signal;async run(e){this.signal?.throwIfAborted(),await this.gpu.runAsync({name:"vision",...e})}async matmul(e,n,i,s,r={}){let o=(r.group??1)>1,a=Cn(n.K);await this.run({program:this.gpu.program(Ex({bits:n.bits,zeros:!!n.zeros,act:r.act??"none",residual:!!r.residual,group:o})),inputs:{uA:e,uW:n.quants,uS:n.scales,...n.zeros&&{uZ:n.zeros},uBias:n.bias,...r.residual&&{uR:r.residual}},uniforms:{uBlocks:{int:a},...o&&{uInTexels:{int:n.K/4/r.group},uGroup:{int:r.group}}},output:i,rect:{x:0,y:0,width:n.N/4,height:s},work:a*(n.bits===4?14:18)})}async blockNorm(e,n,i,s){return this.config.norm==="rms"?this.rmsNorm(e,n,i,s):this.layerNorm(e,n,i,s,this.config.eps)}async layerNorm(e,n,i,s,r){if(!n.bias)throw new Error("A LayerNorm of the vision encoder has no bias.");let o=this.config.width/4;await this.run({program:this.gpu.program(Tx),inputs:{uX:e,uW:n.weight,uB:n.bias},uniforms:{uTexels:{int:o},uEps:r},output:i,rect:{x:0,y:0,width:o,height:s},work:2*o})}async rmsNorm(e,n,i,s){let r=this.config.width/4;await this.run({program:this.gpu.program(Mx),inputs:{uX:e,uW:n.weight},uniforms:{uTexels:{int:r},uEps:this.config.eps},output:i,rect:{x:0,y:0,width:r,height:s},work:r})}async attend(e,n,i,s){let{heads:r,kvHeads:o,headDim:a,width:u}=this.config,c=a/4,h=r/o,l=Math.ceil(s/4),f=this.gpu.limits.maxTextureSize,p=Bx(this.config,s,f),d=this.gpu.texture(q.RGBA32F,l,p*r),m=this.gpu.texture(q.RGBA32F,1,p*r);try{for(let g=0;g<s;g+=p){let w=Math.min(p,s-g);for(let v=0;v<r;v++)await this.run({program:this.gpu.program(Rx(c)),inputs:{uQK:n},uniforms:{uTexels:{int:u/4},uRows:{int:p},uQ0:{int:g},uKeys:{int:s},uRep:{int:h}},output:d,rect:{x:0,y:v*p,width:l,height:w},work:5*c}),await this.run({program:this.gpu.program(Cx),inputs:{uS:d},uniforms:{uWidth:{int:l}},output:m,rect:{x:0,y:v*p,width:1,height:w},work:2*l});await this.run({program:this.gpu.program(Px(c)),inputs:{uS:d,uStats:m,uQKV:e},uniforms:{uWidth:{int:l},uRows:{int:p},uQ0:{int:g},uKeys:{int:s},uVBase:{int:Xi(this.config).qk/4},uRep:{int:h}},output:i,rect:{x:0,y:g,width:u/4,height:w},work:5*l})}}finally{this.gpu.delete(d),this.gpu.delete(m)}}made=new Set;f32(e,n,i,s=e/4){let r=this.gpu.texture(q.RGBA32F,s,n,i&&{format:q.RGBA,type:q.FLOAT,pixels:i});return this.made.add(r),r}free(...e){for(let n of e)this.gpu.delete(n),this.made.delete(n)}open(e){let n=this.config,{gridH:i,gridW:s}=e,r=i*s;if(r>this.maxPatches)throw new RangeError(`An image of ${r} patches is past this GPU's ${this.maxPatches}.`);if(i%n.merge||s%n.merge)throw new RangeError("The patch grid isn't in whole merge blocks.");let o=n.rope?this.f32(n.headDim,r,bS(this.invFreq,i,s,n.merge)):null,a=this.f32(n.width,r);return{view:e,count:r,x:a,next:a,cs:o}}async embed(e){let n=this.config,{gridH:i,gridW:s}=e.view,r=e.view.pixels();if(r.length!==e.count*n.patchValues)throw new RangeError("The image's patches don't match the encoder.");let o=this.f32(n.patchValues,e.count,r),a=this.positions?this.f32(n.width,e.count,yS(this.positions,n.grid,n.width,i,s,n.merge,n.interpolation)):null;await this.matmul(o,this.patch,e.x,e.count,a?{residual:a}:{}),this.free(o,...a?[a]:[]),this.patchNorm&&(await this.rmsNorm(e.x,this.patchNorm,e.next,e.count),[e.x,e.next]=[e.next,e.x])}work(e){let n=this.config,i=n.width,{qkv:s,qk:r}=Xi(n),o=n.mlp==="swiglu",a=n.layers.includes("attention");return{normed:this.f32(i,e),wide:this.f32(Math.max(a?s:0,n.layers.includes("conv")?3*i:0),e),qk:a?this.f32(r,e):null,mixed:this.f32(i,e),inner:this.f32(ar(n),e,void 0,o?ar(n)/4:Yi(n.ffn)),gated:o?this.f32(n.ffn,e,void 0,Yi(n.ffn)):null}}async through(e,n,i){let s=this.config,r=s.width,{count:o}=e,{gridH:a,gridW:u}=e.view;if(await this.blockNorm(e.x,n.norm1,i.normed,o),n.type==="attention"){let c=Xi(s).qk;await this.matmul(i.normed,n.qkv,i.wide,o),await this.run({program:this.gpu.program(Fx({head:s.headDim/4,norm:s.qkNorm,rope:s.rope})),inputs:{uQKV:i.wide,...e.cs&&{uCS:e.cs},...n.qNorm&&n.kNorm&&{uQW:n.qNorm,uKW:n.kNorm}},uniforms:{uQ:{int:r/4},uScale:1/Math.sqrt(s.headDim),...s.qkNorm&&{uEps:s.eps}},output:i.qk,rect:{x:0,y:0,width:c/4,height:o},work:s.qkNorm?s.headDim/4:2}),await this.attend(i.wide,i.qk,i.mixed,o),await this.matmul(i.mixed,n.proj,e.next,o,{residual:e.x})}else await this.matmul(i.normed,n.inProj,i.wide,o),await this.run({program:this.gpu.program(qx),inputs:{uX:i.wide,uK:n.kernel},uniforms:{uTexels:{int:r/4},uGridH:{int:a},uGridW:{int:u},uMerge:{int:s.merge}},output:i.mixed,rect:{x:0,y:0,width:r/4,height:o},work:28}),await this.matmul(i.mixed,n.outProj,e.next,o,{residual:e.x});[e.x,e.next]=[e.next,e.x],await this.blockNorm(e.x,n.norm2,i.normed,o),s.mlp==="swiglu"?(await this.matmul(i.normed,n.fc1,i.inner,o),await this.run({program:this.gpu.program(Nx),inputs:{uX:i.inner},uniforms:{uTexels:{int:s.ffn/4}},output:i.gated,rect:{x:0,y:0,width:s.ffn/4,height:o},work:2}),await this.matmul(i.gated,n.fc2,e.next,o,{residual:e.x})):(await this.matmul(i.normed,n.fc1,i.inner,o,{act:s.mlp}),await this.matmul(i.inner,n.fc2,e.next,o,{residual:e.x})),[e.x,e.next]=[e.next,e.x]}async merge(e,n,{norm:i,linear1:s,linear2:r}){let o=this.config,a=e.count/(o.merge*o.merge);await this.layerNorm(e.x,i,n.normed,e.count,o.mergerEps);let u=this.f32(s.N,a,void 0,Yi(s.N)),c=this.f32(o.outWidth,a);try{return await this.matmul(n.normed,s,u,a,{act:o.mergerAct,group:o.merge*o.merge}),await this.matmul(u,r,c,a),await this.gpu.read(c,{x:0,y:0,width:o.outWidth/4,height:a})}finally{this.free(u,c)}}close(){this.signal=void 0,this.free(...this.made)}async encode(e,n){this.signal=n;try{let i=this.open({gridH:e.gridH,gridW:e.gridW,pixels:()=>e.pixels});i.next=this.f32(this.config.width,i.count),await this.embed(i);let s=this.work(i.count);for(let r of this.blocks)n?.throwIfAborted(),await this.through(i,r,s);return await this.merge(i,s,this.merger)}finally{this.close()}}async encodeStream(e,n,i){this.signal=i;let s=[],r=new Map,o=async h=>{for(let l of s)l.next=r.get(l.count),await h(l),r.set(l.count,l.next)},a=null,u=0,c=null;try{for await(let h of e){if(i?.throwIfAborted(),h.kind==="config"){this.config=oi(h.config);continue}let l=this.configured(),f=this.weights.length;if(h.kind==="patch"){if(s.length)throw new Error("The vision encoder's weights are out of order.");this.takePatch(h);for(let p of n){let d=this.open(p);s.push(d),r.has(d.count)||r.set(d.count,this.f32(l.width,d.count))}await o(p=>this.embed(p))}else{if(!s.length||c)throw new Error("The vision encoder's weights are out of order.");a??=this.work(Math.max(...s.map(d=>d.count)));let p=a;if(h.kind==="block"){let d=this.takeBlock(h,u++);await o(m=>this.through(m,d,p))}else{if(u!==l.layers.length)throw new Error("The vision encoder's weights are incomplete.");let d=this.takeMerger(h);c=[];for(let m of s)c.push(await this.merge(m,p,d))}}this.drop(f),await this.gpu.pace(1,!0)}if(!c)throw new Error("The vision encoder's weights are incomplete.");return c}finally{this.close(),this.dispose()}}};var ke=t=>postMessage({...t,[ai]:!0}),Ix=class{setLogitProcessorRegistry(e){iu=e}onmessage(e){Cw(e.data)?cx(e.data,_S):SS(e.data)&&jS(e.data)}},iu,_S={post:(t,e)=>postMessage({...t,[ai]:!0},{transfer:e??[]}),webgpu:()=>A.webgpu>0&&Rf,collect:async()=>{nu=!0,await Cf()}},$S=new Set(["load","generate","forward","reset","stop","unload","download","frames","claimed","tune","configure"]),Rf=!0;function SS(t){if(typeof t!="object"||t===null||t[ai]!==!0)return!1;let{type:e,model:n,id:i,loadId:s}=t;return typeof e!="string"||!$S.has(e)?!1:e==="load"?typeof n=="string"&&typeof s=="number":(e==="load"||e==="generate"||e==="forward"||e==="reset"||e==="unload"||e==="download")&&typeof n!="string"?!1:e==="generate"||e==="forward"||e==="reset"||e==="stop"||e==="download"?typeof i=="string":e==="claimed"||e==="unload"?typeof i=="number":e==="configure"?t.webgpu==="auto"||t.webgpu===!1:!0}var eu=new Map,AS=0,Tf=new Set;function mi(t,e,n){return n?.aborted||Tf.has(t)?Promise.resolve():new Promise(i=>{let s=++AS,r=()=>{eu.delete(s),n?.removeEventListener("abort",r),i()};eu.set(s,{model:t,resolve:r}),n?.addEventListener("abort",r,{once:!0}),ke({type:"claim",id:s,model:t,bytes:Math.round(e)})})}var Mf=32*2**20,ES=1.4,Gx="per_layer_token_embd.weight";function TS(t,e){return(t-(e?.tensors.get(Gx)?.byteLength??0))*ES}var Ne=null,tu=null,ot=null,cr,Ja=7,MS=.6,Ef=16,Lx=new WeakMap;function FS(t){let e=2166136261;for(let n=0;n<t.length;n++)e=Math.imul(e^t.charCodeAt(n),16777619);return(e>>>0).toString(16)}var Zi=t=>{tu===t&&(tu=null),Ff.get(t)?.(),Ff.delete(t),t.gpu.dispose(),nu=!0},nu=!1,RS=64;async function Cf(){for(;ur;)await ur;if(nu){nu=!1,ur=(async()=>{for(let t=0;t<RS;t++)CS(t),await new Promise(e=>setTimeout(e,0))})();try{await ur}finally{ur=void 0}}}var ur;function CS(t){let e=[];for(let n=0;n<5e4;n++)e.push({round:t});return new ArrayBuffer(16<<20).byteLength+e.length}var zx=async()=>{};function PS(t,e){return t.catch(n=>{throw e(),n})}var Ff=new Map,qS=512,it=class extends Error{constructor(){super("Switched to another model.")}},jx=Rw();async function Ux(t,e,n=.9){let i=await Gs(t),s=i.files.kind==="gguf"?[i.files.model]:[i.files.config,i.files.graph,i.files.data,...i.files.moreData??[]],r=i.tokenizer.chatTemplate?[i.tokenizer.chatTemplate]:[],o=[i.tokenizer.tokenizer,i.tokenizer.config,...r,...s],a=await Promise.all(o.map(Pn)),u=a.every(Boolean),c=o.map(()=>0),h=o.map(()=>0),l=()=>c.reduce((S,$)=>S+$,0),f=()=>{let S=h.reduce(($,T)=>$+T,0);ke({type:"progress",model:t,progress:l()?Math.min(S/l(),1)*n:0,cached:!1,loadedBytes:S,totalBytes:l()})},p=new AbortController,d=()=>p.abort(e.reason);e.aborted?d():e.addEventListener("abort",d,{once:!0});let m=await Promise.allSettled(o.map((S,$)=>a[$]?Promise.resolve(a[$]):jx(`${S.repo}/${S.path}`,(T,O)=>Ls(S,T,O),(T,O)=>{h[$]=T,c[$]=Math.max(c[$],O),f()},p.signal).catch(T=>{throw p.abort(T),T})));e.removeEventListener("abort",d);let g=m.filter(S=>S.status==="rejected").map(S=>S.reason);if(g.length)throw nf(e.aborted?g[0]:p.signal.reason??g[0],e);let w=m.map(S=>S.value),v=i.files.kind==="onnx"&&i.files.generation?await hr(i.files.generation,e).catch(()=>{}):void 0;await Qo(i);let[x,k,...y]=w,b=r.length?y.shift():void 0;return{meta:i,cached:u,tokenizerFile:x,tokenizerConfigFile:k,templateFile:b,generationFile:v,weightFiles:y}}var Ji=.01;async function lr(t,e,n,i=!1,s=!0,r=!1,o=!1){await Cf();let a=await Gs(t);if(typeof OffscreenCanvas>"u")throw new ae("This browser has no OffscreenCanvas in workers.");let u=performance.now(),c={},h=u,l=g=>{let w=performance.now();c[g]=Math.round(w-h),h=w},f=A.webgpu>0&&Rf&&!r?await Yn.create().catch(()=>null):null,p=new Pi(new OffscreenCanvas(1,1),{...f&&{gpu:f},batchSize:A.promptBatch>0?A.promptBatch:qS,...n!==void 0&&{contextLength:n},...i&&{noMrt:["scaled","quad","conv","chunks"],chunkedRecurrence:!1}});tu=p,l("context");let d=!1,m=zx;try{let{maxTextureSize:g}=p.gpu.limits;if(g<8192)throw new ae(`This GPU's textures go up to ${g} texels; the model needs ${8192}.`);let{cached:w,tokenizerFile:v,tokenizerConfigFile:x,templateFile:k,generationFile:y,weightFiles:b}=await Ux(t,e);l("files"),ke({type:"stored",model:t}),ke({type:"progress",model:t,progress:w?0:.9,cached:w});let S=b.reduce((Q,oe)=>Q+oe.size,0);if(e.aborted)throw new it;let $=A.syncReads>0?await Cr(b,{reader:A.readerWorker>0}):{sources:b.map(bn),close:zx};m=$.close,c.readerWorker="reader"in $&&$.reader?1:0;let T=$.sources,O=a.files.kind==="gguf"?await _i(T[0]):void 0,L=Jo(O?Eh(O.metadata):Fm(await BS(y)));if(e.aborted)throw new it;if(await mi(t,TS(S,O),e),e.aborted)throw new it;let _=Cg({tokenizerJson:JSON.parse(await v.text()),tokenizerConfig:JSON.parse(await x.text()),...k&&{chatTemplate:await k.text()},...O?{vocabIds:Eg(O.metadata)}:{modelConfig:JSON.parse(await b[0].text())}}),E=`${p.gpu.limits.renderer}|${navigator.userAgent}|`,C=i?"plain":"mrt",F=`${E}${t}|${C}|`,R=FS(JSON.stringify(A)),N=`${Pi.fingerprint}.${R}`,P=`${F}${N}`,D=await Jd(),M=D[P],I=!!O?.tensors.has(Gx);I&&(p.perLayerSource=bn(b[0]));let B=O&&mp(O),K=M??(s?Zd(D,F,R,Ji)??(B?em(D,E,`|${C}|${N}`,B,Ji):void 0):void 0);d=!M&&!!K,c.calibrationCached=M?1:0,c.calibrationReused=d?1:0,c.engineCode=parseInt(Pi.fingerprint,16);let X=K?.tuned&&pd(K.tuned)?K.tuned:void 0;if(K)p.preferLayout=K.layout,p.headChoice=K.head??null,K.tuned&&(p.tuned=X?fd(K.tuned):{...K.tuned});else if(s){let Q=tm(D,p.gpu.limits.renderer,t,C,Ji);Q&&(p.incumbent={...Q.tuned&&{tuned:Q.tuned},...Q.head&&{head:Q.head}}),c.incumbent=Q?1:0}let ie=a.files.kind==="gguf"?lp(nd(T[0],{header:O,embeddingChunkRows:A.ggufEmbeddingRows>0?A.ggufEmbeddingRows:ki?void 0:512,readAhead:ki?A.ggufReadAhead:Math.min(3,A.ggufReadAhead),releaseReadBuffers:ki,reusePieces:!0})):yd({config:JSON.parse(await b[0].text()),...$.reader&&{readAhead:{reads:A.readerAhead,bytes:A.readerAheadMiB<<20}},releaseReadBuffers:ki&&A.releaseOnnxReads>0,reusePieces:!0,graph:T[1],data:Sd(a.files,T.slice(2))});O=void 0;let se=!K?.calibrated,G=Q=>ke({type:"progress",model:t,progress:(w?0:.9)+(w?1:.1)*Q,cached:w}),H=se?.5:.95,J=0;if(await p.load(ie,Q=>{if(e.aborted)throw new it;if(Q.kind==="config"&&(J=Q.config.numLayers+2),Q.kind==="layer"||Q.kind==="embedding"||Q.kind==="finalNorm"){let oe=Q.kind==="layer"?Q.layer+1:J;G(H*.9*Math.min(oe/J,1))}},e).finally($.close),e.aborted)throw new it;if(G(H),e.aborted)throw new it;if(I&&A.syncReads>0){let Q=await hp(b[0],oe=>ke({type:"log",text:`${t}'s open file handle was closed under it (${oe instanceof Error?oe.message:String(oe)}); another is opened for its rows.`}));Ff.set(p,Q.close),p.perLayerSource=Q.source}X&&(p.tuned=dd(X,p.tuned)),l("weights"),c.headExpanded=p.headChoice?.expanded?1:0,c.headSplit=p.headChoice?.split??p.q6HeadSplit,c.promptPacking=p.tuned.f16Pack??A.f16Pack&3,ke({type:"log",text:`load tuning: ${JSON.stringify({head:p.headChoice,headReport:p.headReport,packing:p.packingReport,rms:p.rmsReport,matvec:p.matvecReport})}`}),c.weightsReading=Math.round(p.loadMs.reading),c.weightsUploading=Math.round(p.loadMs.uploading),c.weightsPacing=Math.round(p.loadMs.pacing),c.f16Init=Math.round(p.loadMs.scratch),c.packingProbe=Math.round(p.loadMs.packing),c.matvecProbe=Math.round(p.loadMs.matvec),c.packingProbeRows=p.packingReport[0]?.rows??0;for(let Q of p.rmsReport)c[`rmsProbe${Q.parts}Ms`]=Math.round(Q.ms);c.rmsParts=p.tuned.rmsParts??A.rmsParts;for(let Q of p.packingReport)c[`packingProbe${Q.matmul==null?"":`Mode${Q.matmul}`}Pack${Q.pack}Ms`]=Math.round(Q.ms);c.toRgba4=Math.round(p.loadMs.convert),c.repackOnnx=Math.round(Dt.ms),c.repackGgufQ4=Math.round(Dt.ggufQ4Ms),c.repackGgufQ8=Math.round(Dt.ggufQ8Ms),c.repackGgufQ6=Math.round(Dt.ggufQ6Ms);for(let Q of Object.keys(Dt))Dt[Q]=0;if(p.layoutChoice?.ms&&(c.layoutProbe=Math.round(p.layoutChoice.ms)),p.layoutChoice&&(c.layoutRgba4DecodeMs=p.layoutChoice.rgba4Ms,c.layoutBytesDecodeMs=p.layoutChoice.bytesMs),p.layoutChoice?.rgba4PrefillMs!=null&&(c.layoutRgba4PrefillMs=p.layoutChoice.rgba4PrefillMs),p.layoutChoice?.bytesPrefillMs!=null&&(c.layoutBytesPrefillMs=p.layoutChoice.bytesPrefillMs),!K?.calibrated){if(await p.tune(()=>e.aborted,{alreadyBusy:!0}),e.aborted)throw new it;ke({type:"log",text:`startup tuning: ${JSON.stringify(p.tuneReport)}`}),l("initialTuning"),G(.8)}await p.warmUp(),l("warmUp"),G(se?.9:.97),c.programs=p.gpu.compiled.count,c.compileMs=Math.round(p.gpu.compiled.ms);for(let[Q,oe]of Object.entries(p.warmCounts))c[`warm_${Q}`]=oe;if(e.aborted)throw new it;c.tunedShortSplit=p.tuned.shortSplit??0,c.tunedF16Matmul=p.tuned.f16Matmul??-1,c.tunedF16Pack=p.tuned.f16Pack??-1,c.tunedFlashDecode=p.tuned.flashDecode??-1;let te=M&&M.selfCheck<=Ji?M.selfCheck:await p.selfCheck();l("selfCheck");let Y=p.layoutChoice&&te<=Ji?{layout:p.layoutChoice.layout,selfCheck:te,calibrated:!0,pacing:K?.pacing,head:p.headChoice??void 0,tuned:{...p.tuned},...B&&{shape:B},at:M&&JSON.stringify(M.tuned)===JSON.stringify(p.tuned)?M.at??Date.now():Date.now()}:null;if(c.total=Math.round(performance.now()-u),e.aborted)throw new it;if(!(te<=Ji)){if(d)throw new ae("Previous GPU tuning failed validation.");if(f)throw new ae(`WebGPU computes the model wrong (relative error ${te.toExponential(1)}).`);if(i)throw new ae(`This GPU computes the model wrong: its startup check against the CPU found a relative error of ${te.toExponential(1)}.`);return Zi(p),PS(lr(t,e,n,!0,!0,r),m)}p.gpu.resetPacing(!0),p.gpu.setPhase("load"),p.gpu.allowPacingRecovery();let V=p.tuned.submissionOverlap;V!=null&&Number.isFinite(V)&&V>=0&&V<=2**34&&p.gpu.primePresentation(p.tuned.submissionWindow??A.presentationFrames,Math.max(A.submissionReads,V),V>0);let W=V===0?void 0:K?.pacing;if(W&&Number.isFinite(W.reads)&&W.reads>0&&W.reads<=2**34&&W.window>=2&&W.window<=128&&W.frameMs>=4&&W.frameMs<=100&&W.window*W.frameMs<=450){let Q=Math.min(1,p.gpu.expectedFrameMs/W.frameMs),oe=Math.max(A.presentationFrames,Math.min(p.gpu.presentationAdvice.cap,Math.round(W.window*W.frameMs/p.gpu.expectedFrameMs)));p.gpu.primePresentation(oe,Math.max(A.submissionReads,Math.round(W.reads*Q)))}if(await mi(t,p.gpu.bytes,e),e.aborted)throw new it;return G(1),Y&&JSON.stringify(Y)!==JSON.stringify(M)&&ph(P,Y),{model:t,contextLength:n,engine:p,tokenizer:_,sampling:L,cached:[],images:new Xa,prefixes:new Ka(Q=>p.freePrefix(Q)),...typeof navigator<"u"&&typeof navigator.storage?.getDirectory=="function"&&{disk:new Ga(Aw(t),[N,F,p.contextLength,...b.map(Q=>`${Q.name}:${Q.size}:${Q.lastModified}`)].join("|"))},claimed:p.gpu.bytes,noteKey:P,note:Y??K,timings:c}}catch(g){if(m(),Zi(p),d&&!e.aborted&&g instanceof ae)return ke({type:"log",text:`${t} didn't load with another load's GPU tuning (${g.message}); tuning afresh.`}),lr(t,e,n,i,!1,r);if(f&&!e.aborted&&x0(g)){if(o||Wi(g)==="storage-full")throw g;return ke({type:"log",text:`${t}'s files didn't download (${g instanceof Error?g.message:String(g)}); trying once more.`}),lr(t,e,n,i,s,r,!0)}if(f&&!e.aborted&&!(g instanceof it))return ke({type:"log",text:`${t} didn't load on WebGPU (${g instanceof Error?g.message:String(g)}); loading it on WebGL 2.`}),lr(t,e,n,i,s,!0);throw g}}function Wx(t){if(t.contextLength!==void 0)return t.contextLength;if(ot?.model===t.model)return ot.contextLength;if(Ne?.model===t.model)return Ne.contextLength}function Pf(t,e){if(Ne?.model===t&&Ne.contextLength===e&&!Ne.engine.gpu.isLost)return Promise.resolve(Ne);if(ot?.model===t&&ot.contextLength===e)return ot.promise;let n=ot?.promise??cr;ot?.abort.abort(),Ne&&(Zi(Ne.engine),Ne=null);let i=new AbortController,r={model:t,contextLength:e,abort:i,promise:(async()=>{if(await n?.catch(()=>{}),i.signal.aborted)throw new it;return lr(t,i.signal,e)})().then(o=>{if(ot!==r)throw Zi(o.engine),new it;return ot=null,Ne=o,o},o=>{throw ot!==r?new it:(ot=null,o)})};return ot=r,r.promise}function Kx(){let t=Ne;if(Ne=null,!!t)try{Zi(t.engine)}catch{}}function NS(t,e){if(Tf.add(t),ot?.model===t){let i=ot.promise.catch(()=>{});cr=i,i.then(()=>{cr===i&&(cr=void 0)}),ot.abort.abort(),ot=null}for(let i of[...eu.values()])i.model===t&&i.resolve();let n=cr;Un=Un.then(async()=>{Ne?.model===t&&(Zi(Ne.engine),Ne=null),await n,await Cf(),Tf.delete(t),ke({type:"unloaded",id:e})})}async function OS(t,e){let n=Hx(e);try{let{cached:i}=await Ux(t,n,1);ke({type:"progress",model:t,progress:1,cached:i}),ke({type:"downloaded",model:t,id:e})}catch(i){ke({type:"download-error",model:t,id:e,message:Za(i),code:Wi(i)})}finally{Ke.delete(e),fr.delete(e)}}var Ke=new Set,fr=new Map;function Hx(t){let e=fr.get(t);return e||(e=new AbortController,fr.set(t,e)),Ke.has(t)&&e.abort(),e.signal}var Za=t=>t instanceof ae?`The GPU failed: ${t.message}`:t instanceof Error?t.message:String(t);async function BS(t){if(t)try{let e=JSON.parse(await t.text());return e&&typeof e=="object"&&!Array.isArray(e)?e:void 0}catch{return}}async function hr(t,e){return await Pn(t)??jx(`${t.repo}/${t.path}`,(n,i)=>Ls(t,n,i),()=>{},e).catch(n=>{throw nf(n,e??new AbortController().signal)})}function DS(t,e){let n=i=>{let s=t.tokenToId(i);if(s==null)throw new Error(`The tokenizer has no ${i} token for images.`);return s};return e.layout==="channel-last"?{kind:"bare",pad:n("<image>"),start:n("<|image_start|>"),end:n("<|image_end|>"),thumbnail:n("<|img_thumbnail|>"),tile:(i,s)=>n(`<|img_row_${i}_col_${s}|>`)}:{kind:"wrapped",start:n("<|vision_start|>"),pad:t.tokenToId("<|image_pad|>")??n("<|image|>"),end:n("<|vision_end|>")}}async function IS(t,e,n,i,s,r){let o=wx(n.chat);if(!o.length)return{prompt:e,keys:e,images:[]};let a=(await Gs(t.model,r)).files;if(!a.vision)throw new Error(`${t.model} doesn't read images.`);let{tokenizer:u,engine:c}=t;t.imageConfig??=px(JSON.parse(await(await hr(a.vision.preprocessor,r)).text()));let h=t.imageConfig,l=DS(u,h),f=u.idToToken(l.pad),p=f===void 0?void 0:vx(n,f,i),d=p?.length===e.reduce((S,$)=>S+($===l.pad?1:0),0)?p:void 0,m=bx(e,l,d);if(m!==o.length)throw new Error(`The prompt has ${m} image slots for ${o.length} images.`);let g=c.gpu.limits.maxTextureSize,w=e.length-m,v=S=>{if(w+=kx(S,l),w>=c.contextLength)throw new pt(`This session is too long for the model: its images alone take it past ${c.contextLength} tokens, the most it can read, reply included. Send fewer or smaller images (detail: "low"), or start a new session.`,"context-length-exceeded")},x=new Map,k=[];for(let S of o){r.throwIfAborted();let $=`${S.detail??"auto"}|${S.url}`,T=x.get($)??(s&&S.url.startsWith("data:")?t.images.getUrl(S):void 0),O,L;T||(L=await $x(S.url,r),O=await Ax(L,S.detail),T=x.get(O)??(s?t.images.get(O):void 0)),T?v(T):(T=await Sx(L,S.detail,h,g,v,r),s&&t.images.set(S,O,T)),x.set($,T),O&&x.set(O,T),k.push(T)}let y=_x(e,l,k,d),b=k.flatMap(S=>S.views);return{prompt:y.tokens,keys:y.keys,images:y.starts.map((S,$)=>({start:S,view:b[$]}))}}async function LS(t,e,n,i){let s=e.filter(({start:m,view:g})=>m+g.height*g.width>n&&!g.features);if(!s.length)return 0;let r=performance.now(),{vision:o}=(await Gs(t.model)).files;if(!o)throw new Error(`${t.model} doesn't read images.`);let{engine:a}=t,u,c,h,l;if("projector"in o){let m=bn(await hr(o.projector,i));({config:u,bits:c,zeros:h}=await Is(m)),l=()=>Kd(m)}else{let[m,g]=await Promise.all([hr(o.graph,i),hr(o.data,i)]),w=new Uint8Array(await m.arrayBuffer());({config:u,bits:c,zeros:h}=Ds(w)),l=()=>Id({graph:w,data:bn(g)})}if(u.outWidth!==a.config.hiddenSize)throw new Error(`The vision encoder writes ${u.outWidth}-wide rows; the model reads ${a.config.hiddenSize}.`);t.imagePositions=u.positions;let f=[...new Set(s.map(({view:m})=>m))],p=f.map(m=>[m.height*u.merge,m.width*u.merge]),d=new Ya(a.gpu);try{i.throwIfAborted(),await mi(t.model,a.gpu.bytes+Dx(u,c,h,p,a.gpu.limits.maxTextureSize),i),i.throwIfAborted();let m=performance.now()-r,g=f.map((v,x)=>({gridH:p[x][0],gridW:p[x][1],pixels:()=>{let k=gx(v,t.imageConfig);if(k.gridH!==p[x][0]||k.gridW!==p[x][1])throw new Error("An image's patches aren't its view's grid.");return k.pixels}})),w=await d.encodeStream(l(),g,i);return f.forEach((v,x)=>{v.features=w[x],v.pixels=null}),m}finally{d.dispose(),mi(t.model,t.claimed)}}async function zS(t){let{id:e}=t,n=performance.now(),i={inputTokens:0,cachedTokens:0,outputTokens:0,firstTokenMs:null,promptMs:0,decodeMs:0};if(Ke.has(e))return ke({type:"done",id:e,stats:i,finishReason:"stop"});let s=await Pf(t.model,Wx(t));if(Ke.has(e))return ke({type:"done",id:e,stats:i,finishReason:"stop"});let r=s.engine.gpu.calibratePromptPacing();return r&&(await r,Ke.has(e))?ke({type:"done",id:e,stats:i,finishReason:"stop"}):yw(s,t.cachePrompt,async()=>{t.reportPhases&&ke({type:"phase",id:e,phase:"processing"});let{engine:o,tokenizer:a}=s,u=o.gpu.compiled.count,c=b0(t.tools,t.toolChoice),h=c.tools.length?c.tools:void 0,l=c.mode==="required"?[a.specialTokens.toolCallEnd,a.tokenToId("<|tool_call_end|>")].filter(ce=>typeof ce=="number"&&ce>=0):[],f=c.mode!=="required";if(t.outputSchema&&c.mode==="required")throw new Error("An output schema can't be combined with a required or named tool choice.");let p=t.outputSchema,d=performance.now(),m=t.prompt!==void 0,g=t.reasoningEffort===void 0?t.templateVariables:{...t.templateVariables,reasoningEffort:t.reasoningEffort},{think:w,thinkEnd:v}=a.specialTokens,x=t.thinking===!1&&!m&&w!==null&&v!==null&&w!==v?0:t.thinkingBudgetTokens,k=pn(t.model).toolFormat??"lfm3",y=m?t.chat:N0(t.chat,k,t.thinking===!1||x===0),b=t.continueFinalMessage??(y?.[y.length-1]?.role==="assistant"||void 0),S={...g,...t.thinking!==void 0&&{enableThinking:t.thinking},addGenerationPrompt:!b&&t.addGenerationPrompt!==!1,...b&&{continueFinalMessage:b}},$=m?a.encode(t.prompt):a.encodeChat(y,{tools:h,...S}),T={chat:y,tools:h},O=ce=>a.applyChatTemplate(ce.chat,{...ce.tools&&{tools:ce.tools},...S}),L=performance.now(),_=Hx(e),E;try{E=await IS(s,$,T,O,t.cachePrompt!==!1,_)}catch(ce){if(Ke.has(e))return ke({type:"done",id:e,stats:i,finishReason:"stop"});throw ce}let{prompt:C,keys:F,images:R}=E;if(!C.length)throw new Error("The prompt has no tokens.");let N=performance.now()-L,P=t.cachePrompt!==!1,D=P&&!m?km(a,C,y,t.thinking,h,g):void 0,M=P&&!m?_m(a,C,y,t.thinking,h,g):void 0,I=performance.now()-d-N,B=a.specialTokens.think,K=!m&&B!==null&&C.lastIndexOf(B)>Math.max(C.lastIndexOf(a.specialTokens.thinkEnd??-1),C.lastIndexOf(a.specialTokens.imStart??-1)),X=new Uint8Array(0),ie=new TextEncoder,se=dw(x,a.specialTokens,()=>m?[]:mw(a,y,{...h&&{tools:h},...S}),ce=>a.isSpecial(ce)||a.isEndOfGeneration(ce)?X:a.tokenBytes(ce),t.thinking===!1||!t.thinkingBudgetMessage?[]:a.encode(t.thinkingBudgetMessage,{addSpecialTokens:!1}),k!=="lfm2"&&a.specialTokens.toolCall!==null?[a.specialTokens.toolCall]:[],t.thinking===!1||!t.thinkingBudgetCloses?void 0:ce=>{let Re=gw(ce);return Re?a.encode(Re,{addSpecialTokens:!1}):[]}),G=pn(t.model).reasoning,H=!!G&&"levels"in G&&!("off"in G.levels),J=p!==void 0&&!K&&B!==null&&!se?.ended&&(t.thinking===!0||H),te=performance.now(),{toolCall:Y}=a.specialTokens,V=(pn(t.model).toolFormat??"lfm3")!=="lfm2"&&w!==null&&a.preservedTokens.has(w)?[w,v,Y].filter(ce=>ce!==null):[],W=p===void 0?void 0:new za(await va({schema:p,tokenizer:a.constraintTokenizer}),a.endOfGeneration,a.specialTokens.thinkEnd,K||J,a.vocabSize,V),Q=pn(t.model).toolFormat??"lfm3",[oe,ve]=Q==="lfm2"?[a.tokenToId("<|tool_call_start|>"),a.tokenToId("<|tool_call_end|>")]:[a.specialTokens.toolCall,a.specialTokens.toolCallEnd],ue=!m&&p===void 0&&(c.mode==="auto"||c.mode==="required")&&c.tools.length&&typeof oe=="number"&&oe>=0&&typeof ve=="number"&&ve>=0?new La({format:Q,tools:c.callable??c.tools,restricted:c.callable!==void 0,parallel:t.parallelToolCalls??a.writesParallelToolCalls(),vocab:ow(a),start:oe,end:ve,eog:[...a.endOfGeneration],think:a.specialTokens.think,thinkEnd:a.specialTokens.thinkEnd,startsInThinking:K,required:c.mode==="required",opensThinking:!K&&B!==null&&(t.thinking===!0||H),thinks:w!==null&&a.preservedTokens.has(w),json:ce=>va({schema:ce,tokenizer:a.constraintTokenizer})}):void 0,ye=performance.now()-te,be,me;try{if(Ke.has(e))return ke({type:"done",id:e,stats:i,finishReason:"stop"});o.setAllowedTokens(null);let ce=o.contextLength-C.length;if(ce<=0)throw new pt(`This session is too long for the model: ${C.length} tokens, and it can read ${o.contextLength} at most, reply included. Start a new session to keep going.`,"context-length-exceeded");let Re=ww(ce,t.maxTokens),Ge=performance.now(),_e=0;for(;_e<s.cached.length&&_e<C.length&&s.cached[_e]===F[_e];)_e++;let Ie=_e===C.length&&o.canResume(_e);t.promptCacheBytes!==void 0&&s.prefixes.setBudget(t.promptCacheBytes),t.promptCacheDiskBytes!==void 0&&s.disk&&await s.disk.setBudget(t.promptCacheDiskBytes);let Wt=P&&!m&&!Ie,vn=o.rewindPosition(Math.min(_e,C.length-1));if(Wt&&s.disk&&s.prefixes.budget>0)try{let z=s.prefixes.match(F,C.length-1)?.keys.length??0,Z=await Ew(s.disk.match(F,C.length-1,Math.max(vn,z),s.prefixes.budget),_);if(Ke.has(e))return ke({type:"done",id:e,stats:i,finishReason:"stop"});if(Z){let re=Z.textures.reduce((le,Ce)=>le+Ce.bytes.byteLength,0);if(s.prefixes.makeRoom(re)){let le=o.importPrefix(Z.position,Z.textures);le&&s.prefixes.add(Z.keys,re,le)}}}catch(z){if(o.gpu.isLost)throw z;ke({type:"log",text:`Couldn't read a prompt prefix from disk: ${z instanceof Error?z.message:String(z)}`})}let Wn=Wt?s.prefixes.match(F,C.length-1):void 0,pr=Wn&&Wn.keys.length>vn?Wn:void 0,gt;pr?(s.cached.length=0,gt=await o.restorePrefix(pr.state),s.cached.push(...pr.keys),me=pr.keys,_e=gt):(gt=Ie?o.resume(_e):o.rewind(Math.min(_e,C.length-1)),s.cached.length=gt);let qf;if(P&&_e>0&&!Ie&&D!==void 0&&D>gt){let z=gt;for(let Z of o.batchSizes(C.length-gt)){if(z+=Z,z>D)break;qf=z}}let Qx=P&&!m&&_e>0&&!Ie?bm(a,C,y[0]?.role??"user",t.thinking,g):0,Nf=cp({shared:_e,declared:D,retained:o.snapshotPosition("prefix"),previousShared:s.previousShared,natural:qf,framing:Qx});Ie||(s.previousShared=Nf.previousShared);let Vx=performance.now()-Ge,Xx=performance.now(),Of;try{Of=await LS(s,R,gt,_)}catch(z){if(Ke.has(e))return ke({type:"done",id:e,stats:{...i,inputTokens:C.length,cachedTokens:gt},finishReason:"stop"});throw z}o.setImages(R.map(({start:z,view:Z})=>({start:z,height:Z.height,width:Z.width,features:Z.features})),s.imagePositions);let Yx=performance.now()-Xx,Bf=performance.now(),es=Nf.prefix,Jx=P&&es!==void 0&&es>gt&&es<=_e&&_e>0,Zx=P&&D!==void 0&&D>gt&&D<C.length&&s.prefixes.budget>0&&!R.some(z=>z.start<D)&&!s.prefixes.has(F.slice(0,D));Ke.has(e)||await o.preparePrompt(C.length);let Df=await $m(o,C,gt,s.cached,{keys:F,stop:()=>Ke.has(e),prefix:es,...Zx?{observedPrefix:D}:Jx&&{observedPrefix:es},anchor:M,checkpoints:P});P&&!m&&!Ke.has(e)&&(be=bw(o,s.prefixes,s.cached.length,F,R,D,{lost:()=>o.gpu.isLost,log:z=>ke({type:"log",text:z})}));let je={inputTokens:C.length,cachedTokens:gt,outputTokens:0,firstTokenMs:null,promptMs:performance.now()-Bf,tokenizeMs:I,schemaMs:ye,...R.length&&{imagesMs:N+Yx,visionLoadMs:Of},cacheRestoreMs:Vx,cacheMatchedTokens:_e,cachePrefixTokens:o.snapshotPosition("prefix")??0,cacheAnchorTokens:o.snapshotPosition("anchor")??0,decodeMs:0,...se?.stats};if(Ke.has(e)||Re<=0||s.cached.length<C.length){if(W&&!Ke.has(e))throw new Error("Structured output was truncated before generation could produce a schema-valid answer.");return ke({type:"done",id:e,stats:je,finishReason:Re<=0&&!Ke.has(e)?"length":"stop"})}let _t=Jo(s.sampling,t.sampling),sn=a.vocabSize,su=_t.temperature<=0||_t.top_k===1,dr=iu?.get(t.model),If=t.logitBias?Object.entries(t.logitBias).map(([z,Z])=>[Number(z),Z]).filter(([z])=>Number.isInteger(z)&&z>=0&&z<sn):[],rn=!(!!t.logprobs||If.length>0||!!dr||(_t.frequency_penalty??0)!==0)&&(su||_t.top_k>0&&_t.top_k<=Fs),ts,Lf=(z,Z)=>({token:a.decode([z],{skipSpecialTokens:!0}),logprob:Z,bytes:Array.from(a.tokenBytes(z))}),mr=!!t.logprobs,ns=[],gr=[],ev=0,zf=0,tv=z=>{mr&&(ns.push({entries:gr,end:ev+=z.length}),gr=[])},ru=()=>{let z=[];for(;ns.length&&ns[0].end<=zf;)z.push(...ns.shift().entries);return z},wr=[],gi=0,is=0,xr=m?null:of({format:pn(t.model).toolFormat??"lfm3",parseTools:!1}),ou=z=>{let Z=is+z.length,re=[];for(;wr.length&&wr[0]<Z;)re.push(wr.shift()-is);is=Z,xr?.push(z,re);let le=re.length?{special:re}:{};if(!mr)return ke({type:"token",id:e,text:z,...le});zf+=z.length;let Ce=ru();ke({type:"token",id:e,text:z,...Ce.length&&{logprobs:Ce},...le})},wi=$h(rn?{..._t,repetition_penalty:1,presence_penalty:0}:_t),vr=new Fi(_t.repeat_last_n??64);rn?(vr.push(C),o.setSeen(vr.entries().map(([z])=>z),sn)):wi.see(C);let xi=!1,Kf=()=>{xi||!se?.ended||B===null||(xi=!0,rn&&o.refuse(B))};Kf();let yr=t.seed===void 0?void 0:Fw(t.seed),br=z=>{let Z=yr?Ah(z,yr(je.outputTokens)):Ii(z);return z.of&&(ts={token:Z,of:z.of}),Z},nv=(z,Z)=>{let re=yr?Tm(z,Z,yr(je.outputTokens)):Em(z,Z);return z.of&&(ts={token:re.kept?Z:re.token,of:z.of}),re},on=[],kr=()=>rn&&t.pipeline!==!1&&(on.length<Ef/2||on.filter(Boolean).length>=MS*on.length),ss=-1,Gf=(z,Z)=>{if(!rn||kr())return;let re=0;for(let le=1;le<z.p.length;le++)z.p[le]>z.p[re]&&(re=le);on.push(z.ids[re]===Z),on.length>Ef&&on.shift()},iv=z=>{if(ue?.holding||W&&!W.answering&&yn.closing>0||Qf()!==null)return[];let Z=ue?z.indexOf(oe):-1;if(Z>=0&&(z=z.slice(0,Z)),f)return z;let re=z.findIndex(le=>l.includes(le));return re<0?z:z.slice(0,re)},au=Lx.get(o);au||Lx.set(o,au=bh(Ja));let qt=new Yo(Ja,void 0,void 0,void 0,void 0,au),jf=!1,Uf=z=>iv(Sm(tp,z,jf?A.draftMatch:A.draftStart)),Wf=()=>t.speculative!==!1&&o.canDraft,sv=async z=>{if(z<=0||!Wf())return[];qt.startAfter=o.draftsReady?1:2;let Z=Uf(z);return!o.draftsReady&&qt.peek(Z)>0?(await o.prepareDraftBatches(),qt.watch(Z),[]):Z.slice(0,qt.choose(Z))},rv=()=>{if(!Wf())return!1;qt.startAfter=o.draftsReady?1:2;let z=Uf(Ja),Z=z.length>0&&!o.draftsCompiling&&qt.peek(z)>0;return Z||qt.watch(z),Z},Hf,rs=null;if(!f){rs=new Uint32Array(Math.ceil(sn/32)).fill(4294967295);for(let z of a.endOfGeneration)z>=0&&z<sn&&(rs[z>>>5]&=~(1<<(z&31)))}let uu,ov=z=>z?(uu?.from!==z&&(uu={from:z,mask:z.map((Z,re)=>Z&rs[re])}),uu.mask):rs,_r=pn(t.model).toolFormat??"lfm3",$r=_r!=="lfm2"?"<tool_call>":void 0,yn=fa({startsInThinking:K,format:_r}),av=z=>a.encode("</think>".slice(z),{addSpecialTokens:!1}),uv=$r&&a.specialTokens.toolCall!==null?[a.specialTokens.toolCall]:[],cv=()=>$r?uv:Ng(a,sn,z=>a.isSpecial(z)?void 0:a.tokenBytes(z),yn.closing),Qf=()=>{let z=yn.opening;return z===null||!se?null:xi?{held:z,trailing:!1}:se.limit===0&&!se.ended?{held:z,trailing:!0}:null},os,lv=z=>{let Z=Qf();if(Z===null)return z;let{held:re,trailing:le}=Z;if(os?.held!==re||os.trailing!==le||os.from!==z){let Ce=z?z.slice():new Uint32Array(Math.ceil(sn/32)).fill(4294967295);for(let ze of Og(a,sn,Oe=>a.isSpecial(Oe)?void 0:a.tokenBytes(Oe),re,le))Ce[ze>>>5]&=~(1<<(ze&31));os={held:re,trailing:le,from:z,mask:Ce}}return os.mask},Vf=()=>{let z=ue?.mask()??null,Z=z??(W?W.mask(W.answering?void 0:cv()):null),re=lv(!f&&rs&&!W&&!z?ov(Z):Z);return(W?.answering||z||Hf!==re)&&o.setAllowedTokens(re),Hf=re,re??void 0},vi=()=>!0,Sr=()=>vi()?_t.repetition_penalty:1,Ar=()=>vi()?_t.presence_penalty:0,Er=async(z,Z=!1)=>{await ue?.ready();let re=Vf();if(su&&rn){let[Ee]=await o.argmax(z,1,Sr(),[],Z,Ar());return Z&&o.guessing&&(ss=o.guessedToken),{ids:Int32Array.of(Ee),p:Float32Array.of(1)}}if(rn){let{ids:Ee,logits:$t,unmasked:at}=await o.candidates(z,_t.top_k,Sr(),Z,Ar(),!!re);return Z&&o.guessing&&(ss=o.guessedToken),Xf(Ee,$t,at,re)}let le=await o.logits(z);le.length>sn&&le.fill(-1/0,sn),dr&&(le=dr.processLogits(le));for(let[Ee,$t]of If)le[Ee]+=$t;xi&&(le[B]=-1/0);let Ce=re?le.slice():le;re&&xw(le,re);let ze=t.logprobs?Mm(le,t.topLogprobs??0,Lf):void 0,Oe=re?Sh(wi.distribution(Ce,vi()),()=>wi.distribution(le,vi()),Ee=>et(re,Ee)):wi.distribution(le,vi());return ze?{...Oe,of:ze}:Oe},Xf=(z,Z,re,le)=>{let Ce=ze=>{let Oe=wi.distribution(ze.logits);return{ids:Int32Array.from(Oe.ids,Ee=>ze.ids[Ee]),p:Oe.p}};return!re||!le?Ce({ids:z,logits:Z}):Sh(Ce(re),()=>Ce({ids:z,logits:Z}),ze=>et(le,ze))},hv=async(z,Z,re,le)=>{let Ce=null;if(le)o.setAllowedTokenRows(le),Ce=le;else{await ue?.ready();let Ee=Vf();Ce=Ee?[Ee]:null}let ze=vi()?vr.ahead(Z):[];if(su){let Ee=await o.argmax(0,z,Sr(),ze,re,Ar());return re&&o.guessing&&(ss=o.guessedToken),Array.from(Ee,$t=>({ids:Int32Array.of($t),p:Float32Array.of(1)}))}let Oe=await o.pick(0,z,_t.top_k,Sr(),ze,re,0,Ar(),Ce!==null);return re&&o.guessing&&(ss=o.guessedToken),Oe.map(({ids:Ee,logits:$t,unmasked:at},St)=>Xf(Ee,$t,at,Ce&&Ce[Ce.length===1?0:St]))},Tr=Mw(t.stop),Hn=!1,Yf=!1,Qn="",as=!1,cu=f?void 0:Qs({format:_r}),Jf=[],yi="",lu=[],hu=Tr&&!m?of({format:_r,parseTools:Ca(t)}):null,fu=0,pu=(z,Z)=>{if(Z&&wr.push(gi+z.length-Z.length),gi+=z.length,Tr&&(yi+=z,hu?.push(z,Z?[z.length-Z.length]:[])),tv(z),!Tr)return ou(z),!0;let re=Tr.push(z);fu+=re.text.length,Hn=re.stopped;let le=hu?hu.outside(fu):fu;if(le>is){let Ce=le-is,ze=yi.slice(0,Ce);yi=yi.slice(Ce),ou(ze)}return!Hn};K&&(pu(Xe,Xe),cu?.push(Xe,[0]));let du=async()=>{let z=se?.forcedToken??null;if(z===null)return null;if(W?.answering)return et(W.mask(),z)?z:null;if(!ue)return z;await ue.ready();let Z=ue.mask();return!Z||et(Z,z)?z:null},an=J?B:await du()??br(await Er(Df,kr()));je.promptMs=performance.now()-Bf,t.reportPhases&&!Ke.has(e)&&ke({type:"phase",id:e,phase:"generating"});let Zf=performance.now();je.firstTokenMs=Zf-n;let ep=a.createStreamDecoder({special:"preserved"}),us=z=>a.isEndOfGeneration(z),tp=C.slice(),Mr=z=>{je.outputTokens++;let{text:Z,special:re}=us(z)?{text:""}:ep.pushPiece(z),le=re?[Z.length-re.length]:[],Ce=yn.thinking,ze=re?ie.encode(re):us(z)||a.isSpecial(z)?X:a.tokenBytes(z);us(z)||yn.observe(Z,ze,re);let Oe=Ce&&!yn.thinking;if(W?.observe(z,Oe),ue?.observe(z,Z),dr?.processSampledToken(z),mr&&!us(z)&&gr.push(ts?.token===z?ts.of(z):{...Lf(z,0),top_logprobs:[]}),ts=void 0,us(z))return Yf=!0,!1;let Ee={from:gi,to:gi,forced:se?.forcedToken===z};Jf.push(Ee);let $t=re??Dh(ze);if(lu.push({place:Ee,bytes:ze.length,...$t!==void 0&&{text:$t}}),Z&&pa(Z,gi,lu.splice(0)),rn)for(let[at,St]of vr.push([z],!0))o.setSeenState(at,St);else wi.see([z],!0);if(qt.drawn(z),tp.push(z),se?.observe(z,yn,av),Kf(),!f&&cu&&Z){for(let at of cu.push(Z,le))if(at.kind==="answer"){if($r){for(let St of at.tags??[])at.text.startsWith("<tool_call>",St)?as=!0:as&&at.text.startsWith("</tool_call>",St)&&(f=!0);continue}if(Qn+=at.text,!as){let St=Qn.lastIndexOf("<|tool_call_start|>");St>=0&&(as=!0,Qn=Qn.slice(St))}as&&Qn.includes("<|tool_call_end|>")&&(f=!0),Qn=Qn.slice(-32)}}return Z&&!pu(Z,re)?!1:je.outputTokens<Re},un=Mr(an);for(;un&&!Ke.has(e);){let z=performance.now();if(o.guessing){let Qt=ss===an;if(on.push(Qt),on.length>Ef&&on.shift(),Qt){o.keepGuess(),s.cached.push(an);let cs=je.outputTokens<Re-1&&o.position<o.contextLength-1&&!rv()&&kr(),bi=await Er(0,cs);an=await du()??br(bi),cs||Gf(bi,an),qt.alone(performance.now()-z),un=Mr(an);continue}o.dropGuess()}let Z=await sv(Math.min(Ja,Re-je.outputTokens-1,o.contextLength-o.position-1)),re=!!W?.answering,le=!!ue?.holding,Ce=xi,ze=W?.answering?W.previewAnswerDrafts(Z):void 0,Oe=ze?.drafts??Z,Ee=[an,...Oe],$t=o.gpu.compiled.count;Df=await o.forwardHidden(Ee,{draft:Oe.length>0});let at=kr()&&(Oe.length===0||A.guessDrafts>0)&&je.outputTokens+Oe.length<Re-1&&o.position<o.contextLength-1,St=rn?await hv(Ee.length,Oe,at,ze?.masks):null,Ht=1,Vn=-1,gu=-1;for(let Qt=0;Qt<Ee.length&&un;Qt++){let wu=await du();if(wu!==null){Vn=wu;break}if(Oe.length>0&&(!re&&W?.answering||!le&&ue?.holding||W&&!W.answering&&yn.closing>0||xi!==Ce)){gu=Ht-1;break}let cs=Qt+1===Ee.length,bi=St?St[Qt]:await Er(Qt,cs&&at);if(cs){Vn=br(bi),at||Gf(bi,Vn);break}let ap=nv(bi,Ee[Qt+1]);if(!ap.kept){Vn=ap.token;break}Ht++,un=Mr(Ee[Qt+1])&&!Ke.has(e)}let op=performance.now()-z;if(Oe.length?(qt.checkedBatch(Oe.length,Ht-1,op,un?Oe.length:Ht-1,o.gpu.compiled.count!==$t),jf=Ht>1,je.draftBatches=(je.draftBatches??0)+1,je.draftsChecked=(je.draftsChecked??0)+(un?Oe.length:Ht-1),je.draftsKept=(je.draftsKept??0)+Ht-1):qt.alone(op),Oe.length&&(o.guessing&&Ht<Ee.length&&o.dropGuess(),o.accept(Ht)),s.cached.push(...Ee.slice(0,Ht)),gu>=0&&un&&(o.dropGuess(),Vn=br(await Er(gu,!1))),!un||Vn<0)break;an=Vn,un=Mr(an)}o.dropGuess();let Fr=ep.flush();Fr&&pa(Fr,gi,lu.splice(0)),Fr&&!Hn&&pu(Fr),!Hn&&yi&&ou(yi);let np=mr?Hn?ru():[...ru(),...ns.splice(0).flatMap(z=>z.entries),...gr]:[];P&&o.snapshot(),je.decodeMs=performance.now()-Zf,se&&Object.assign(je,se.stats),xr?.finish({finishReason:"stop"});let ip=xr?Bg(Jf,xr.reasoning):0;(se||$r===void 0||ip>0)&&(je.thinkingTokens=ip);let mu=o.gpu.compiled.count-u;if(mu>0){let Z=[...o.gpu.compiled.times.keys()].slice(-mu).map(re=>re.split(`
`).filter(le=>le.startsWith("uniform")).map(le=>le.split(" ")[2]?.replace(";","")).filter(le=>le&&!/^u(PairSplit|SliceStride|SplitIn)$/.test(le)).slice(0,4).join(","));ke({type:"log",text:`${mu} programs compiled during request ${e}: ${Z.join(" | ")}`})}if(o.gpu.bytes>s.claimed+Mf&&(s.claimed=o.gpu.bytes,mi(s.model,s.claimed)),W&&!Ke.has(e)&&!Hn&&!W.complete)throw new Error("Structured output was truncated before the JSON Schema was satisfied (output token or context limit).");let fv=!Yf&&!Hn&&!Ke.has(e)&&je.outputTokens>=Re?"length":"stop",sp=o.gpu.validatedPresentation??(o.gpu.presentationAdvice.relaxation?s.note?.pacing:void 0),rp=!o.gpu.presentationAdvice.relaxation&&o.tuned.submissionOverlap!==0;rp&&(o.tuned.submissionOverlap=0),s.note&&(rp||JSON.stringify(s.note.pacing)!==JSON.stringify(sp))&&(s.note={...s.note,tuned:{...o.tuned},pacing:sp},ph(s.noteKey,s.note)),ke({type:"done",id:e,stats:je,finishReason:fv,...np.length&&{logprobs:np}})}finally{W?.dispose(),ue?.dispose(),o.setAllowedTokens(null),o.dropGuess(),me&&s.disk&&await s.disk.touch(me).catch(()=>{}),be&&!o.gpu.isLost&&await Tw(s.disk,ce=>s.prefixes.holds(ce),o,be,ce=>ke({type:"log",text:ce})),!o.gpu.isLost&&o.gpu.bytes>s.claimed+Mf&&(s.claimed=o.gpu.bytes,mi(s.model,s.claimed))}})}async function KS(t){let e=await Pf(t.model,Wx(t)),{engine:n}=e,i=t.inputIds;if(!i.length)throw new Error("forwardTokensAndSample needs at least one token.");let s=e.tokenizer.vocabSize;if(i.some(c=>!Number.isInteger(c)||c<0||c>=s))throw new Error(`Token ids go from 0 to ${s-1}.`);if(n.position+i.length>n.contextLength)throw new pt(`This session is too long for the model: ${n.position+i.length} tokens, and it can read ${n.contextLength} at most. Call resetChat() to start again.`,"context-length-exceeded");n.dropGuess(),n.setAllowedTokens(null);let r=await n.forward(i);for(let c of i)e.cached.push(c);n.gpu.bytes>e.claimed+Mf&&(e.claimed=n.gpu.bytes,mi(e.model,e.claimed)),r.length>s&&(r=r.subarray(0,s));let o=iu?.get(t.model);o&&(r=o.processLogits(r));let a=$h(Jo(e.sampling,t.sampling));a.see(e.cached);let u=Ii(a.distribution(r));o?.processSampledToken(u),ke({type:"forwarded",id:t.id,token:u})}function GS(t){Ne?.model===t.model&&(Ne.cached.length=0,Ne.prefixes.clear(),Ne.engine.reset()),iu?.get(t.model)?.resetState(),ke({type:"reset-done",id:t.id})}var Un=Promise.resolve();function jS(t){if(t.type==="frames")tu?.gpu.observeFrames(t.intervalMs,t.expectedMs,t.frames,t.startedAt,t.meanMs);else if(t.type==="claimed")eu.get(t.id)?.resolve();else if(t.type==="tune")Object.assign(A,t.values);else if(t.type==="configure")Rf=t.webgpu!==!1;else if(t.type==="load"){let{model:e,contextLength:n,loadId:i}=t;t.meta&&Ns(t.meta),Un=Un.then(()=>{let s=Ne&&new WeakRef(Ne);Pf(e,n).then(r=>{ke({type:"ready",model:e,loadId:i,contextLength:r.engine.contextLength,...r!==s?.deref()&&{timings:r.timings}})},r=>{r instanceof it||ke({type:"load-error",model:e,loadId:i,message:Za(r),code:Wi(r)})})})}else t.type==="stop"?(Ke.add(t.id),fr.get(t.id)?.abort()):t.type==="unload"?NS(t.model,t.id):t.type==="download"?(t.meta&&Ns(t.meta),OS(t.model,t.id)):t.type==="reset"?Un=Un.then(()=>{try{GS(t)}catch(e){ke({type:"error",id:t.id,message:Za(e),code:Wi(e)})}}):(t.type==="generate"||t.type==="forward")&&(Un=Un.then(()=>t.type==="generate"?zS(t):KS(t)).catch(e=>{let n=!!Ne?.engine.gpu.isLost;if(n)Kx();else if(Ne){Ne.cached.length=0;try{Ne.engine.reset()}catch{Kx()}}ke({type:"error",id:t.id,message:Za(e),code:n?"gpu-context-lost":Wi(e)})}).finally(()=>{Ke.delete(t.id),fr.delete(t.id)}))}export{Je as a,b2 as b,a3 as c,qd as d,u3 as e,c3 as f,oh as g,Nd as h,Od as i,Ua as j,qw as k,ai as l,rF as m,i3 as n,Lo as o,ri as p,Ns as q,s3 as r,pn as s,Os as t,bn as u,Wo as v,Pn as w,Vd as x,A3 as y,Xd as z,P2 as A,CM as B,m$ as C,of as D,W0 as E,PM as F,H0 as G,qM as H,NM as I,Q0 as J,OM as K,BM as L,DM as M,IM as N,ZM as O,N3 as P,Gs as Q,Ix as R};
