/* Almacenamiento Hotel v2.69: migración automática y guardado transaccional. */
(function () {
'use strict';
const native = window.localStorage;
const H = window.H269 = { state:'starting', db:null, cache:new Map(), committed:new Map(), dirty:new Set(), flushing:false, scheduled:false, error:null, persistent:false, waiters:[], verified:false, stats:{compressed:0,images:0}, images:new Map(), uriIds:new Map() };
const cover = document.createElement('div'); cover.id='hotel-storage-overlay';
cover.style.cssText='position:fixed;inset:0;z-index:2147483647;background:#f3f6fa;color:#16324f;display:flex;align-items:center;justify-content:center;padding:24px;font:16px Arial,sans-serif;text-align:center';
const box=document.createElement('div');box.style.maxWidth='620px';cover.appendChild(box);document.body.appendChild(cover);
// El guardado ordinario conserva el bloqueo de clics, pero no tapa la pantalla con un fondo blanco.
// Preparación, migración y errores siguen mostrando su mensaje completo.
const show = (title,text,backgroundSave=false) => {box.replaceChildren();const h=document.createElement('h2');h.textContent=title;const p=document.createElement('p');p.textContent=text;box.append(h,p);cover.style.background=backgroundSave?'transparent':'#f3f6fa';box.style.opacity=backgroundSave?'0':'1';cover.setAttribute('aria-busy',backgroundSave?'true':'false');cover.setAttribute('role','status');cover.style.display='flex';};
const hide=()=>{if(H.state==='ready'&&!H.flushing&&!H.dirty.size)cover.style.display='none';};
show('Preparando almacenamiento','No cierres esta pestaña. Se conservarán y verificarán los datos de este navegador antes de permitir operaciones.');
const req=r=>new Promise((resolve,reject)=>{r.onsuccess=()=>resolve(r.result);r.onerror=()=>reject(r.error);});
const done=t=>new Promise((resolve,reject)=>{t.oncomplete=()=>resolve();t.onabort=()=>reject(t.error||new Error('Transacción cancelada'));t.onerror=()=>{};});
const transaction=(stores,mode)=>{try{return H.db.transaction(stores,mode,{durability:'strict'});}catch(_){return H.db.transaction(stores,mode);}};
const snapshot=()=>{const m=new Map();for(let i=0;i<native.length;i++){const k=native.key(i);if(k&&k.startsWith('hotel_'))m.set(k,native.getItem(k));}return m;};
// Las imágenes se guardan como Blob deduplicado; cada registro conserva su texto exacto al leer.
const imagePattern=/data:image\/[A-Za-z0-9.+-]+;base64,[A-Za-z0-9+/=]+/g;
const bytesToBase64=bytes=>{let s='';for(let i=0;i<bytes.length;i+=32768)s+=String.fromCharCode(...bytes.subarray(i,i+32768));return btoa(s);};
async function encode(raw,files){
 const parts=[];let cursor=0;imagePattern.lastIndex=0;let match;
 // No mantener estado del regex global durante los await de hash.
 const matches=[...raw.matchAll(new RegExp(imagePattern.source,'g'))];
 for(const m of matches){
  const uri=m[0],comma=uri.indexOf(','),header=uri.slice(0,comma+1),b64=uri.slice(comma+1);
  if(b64.length<2048)continue;
  let bytes,id=H.uriIds.get(uri);
  if(!id||(!H.images.has(id)&&!files.has(id))){
   try{const binary=atob(b64);bytes=Uint8Array.from(binary,c=>c.charCodeAt(0));if(bytesToBase64(bytes)!==b64)continue;}catch(_){continue;}
   const digest=await crypto.subtle.digest('SHA-256',bytes);id=[...new Uint8Array(digest)].map(x=>x.toString(16).padStart(2,'0')).join('');H.uriIds.set(uri,id);
  }
  parts.push(raw.slice(cursor,m.index));parts.push({image:id,header});cursor=m.index+uri.length;
  if(!H.images.has(id)&&!files.has(id))files.set(id,new Blob([bytes],{type:'application/octet-stream'}));
 }
 if(!parts.length&&raw.length<16384)return raw;
 parts.push(raw.slice(cursor));const text=JSON.stringify(parts);let body=text,codec='text';
 if(typeof CompressionStream!=='undefined'&&typeof DecompressionStream!=='undefined'&&text.length>=16384){
  const zipped=await new Response(new Blob([text]).stream().pipeThrough(new CompressionStream('gzip'))).blob();
  if(zipped.size<new Blob([text]).size){body=zipped;codec='gzip';}
 }
 // Sin referencias ni compresión, no añadir una envoltura innecesaria.
 if(parts.length===1&&codec==='text')return raw;
 return {hotelEncoding:270,codec,body};
}
async function decode(record,files){
 if(typeof record==='string')return record;
 if(!record||record.hotelEncoding!==270)throw new Error('Formato de almacenamiento no reconocido');
 let text=record.body;
 if(record.codec==='gzip'){
  if(typeof DecompressionStream==='undefined')throw new Error('Actualiza el navegador para leer los datos comprimidos');
  text=await new Response(record.body.stream().pipeThrough(new DecompressionStream('gzip'))).text();
 }else if(record.codec!=='text')throw new Error('Compresión no reconocida');
 const parts=JSON.parse(text);if(!Array.isArray(parts))throw new Error('Contenido comprimido no válido');
 const out=[];
 for(const item of parts){
  if(typeof item==='string'){out.push(item);continue;}
  if(!item||typeof item.image!=='string'||typeof item.header!=='string')throw new Error('Referencia de archivo no válida');
  let b64=H.images.get(item.image);
  if(b64===undefined){const blob=files.get(item.image);if(!(blob instanceof Blob))throw new Error('Falta un archivo referenciado; operaciones detenidas');
   const bytes=new Uint8Array(await blob.arrayBuffer()),digest=await crypto.subtle.digest('SHA-256',bytes),id=[...new Uint8Array(digest)].map(x=>x.toString(16).padStart(2,'0')).join('');
   if(id!==item.image)throw new Error('El archivo no coincide con su huella');b64=bytesToBase64(bytes);H.images.set(id,b64);
  }
  H.uriIds.set(item.header+b64,item.image);out.push(item.header+b64);
 }
 return out.join('');
}
const readRaw=async store=>{const t=transaction([store],'readonly'),d=done(t);const[keys,vals]=await Promise.all([req(t.objectStore(store).getAllKeys()),req(t.objectStore(store).getAll())]);await d;return new Map(keys.map((k,i)=>[k,vals[i]]));};
const readAll=async store=>{
 const raw=await readRaw(store);if(store!=='datos'&&store!=='origen')return raw;
 const files=await readRaw('archivos'),out=new Map();for(const[k,v]of raw)out.set(k,await decode(v,files));return out;
};
async function encodeMap(values){const files=new Map(),records=new Map();for(const[k,v]of values)records.set(k,v===null?null:await encode(v,files));return{files,records};}
async function writeEncoded(values,stores,metaKey){
 const prepared=await encodeMap(values);
 // Verificar representación antes de sustituir el dato anterior. Archivos + registros van juntos.
 const allFiles=await readRaw('archivos');for(const[k,v]of prepared.files)allFiles.set(k,v);
 for(const[k,v]of prepared.records){if(v!==null&&await decode(v,allFiles)!==values.get(k))throw new Error('La representación optimizada no coincide con el original');}
 const t=transaction([...new Set(stores.concat(['archivos','meta']))],'readwrite'),d=done(t);
 for(const[k,v]of prepared.files)t.objectStore('archivos').put(v,k);
 for(const store of stores)for(const[k,v]of prepared.records){if(v===null)t.objectStore(store).delete(k);else t.objectStore(store).put(v,k);}
 if(metaKey)t.objectStore('meta').put({version:270,date:new Date().toISOString(),keys:values.size},metaKey);
 await d;H.stats.compressed+= [...prepared.records.values()].filter(v=>v&&v.codec==='gzip').length;H.stats.images=allFiles.size;
}
H.inspect=async()=>{
 await H.idle();const data=await readRaw('datos'),origin=await readRaw('origen'),files=await readRaw('archivos');
 let bytes=0,compressed=0;const add=v=>{if(typeof v==='string')bytes+=new Blob([v]).size;else if(v&&v.hotelEncoding===270){bytes+=v.body instanceof Blob?v.body.size:new Blob([v.body]).size;if(v.codec==='gzip')compressed++;}};
 data.forEach(add);origin.forEach(add);files.forEach(v=>bytes+=v.size);let estimate=null;try{estimate=await navigator.storage.estimate();}catch(_){}
 return {tipo:'IndexedDB',version:270,estado:H.state,verificado:H.verified,persistente:H.persistent,cajas:data.size,archivosUnicos:files.size,registrosComprimidos:compressed,bytesContenidoAproximados:bytes,usoOrigen:estimate&&estimate.usage,cuotaOrigen:estimate&&estimate.quota};
};
H.readAll=readAll;

const fail=e=>{H.state='failed';H.error=e;H.cache=new Map(H.committed);H.dirty.clear();H.flushing=false;H.scheduled=false;if(H.app){H.app.guard.blocked=true;H.app.cloud.enabled=false;H.app.cloud.ready=false;}show('No se confirmó el guardado','Las operaciones están detenidas. '+(e&&e.name==='QuotaExceededError'?'El almacenamiento del dispositivo no tiene espacio disponible.':'No se pudo verificar el almacenamiento.')+' No repitas cobros ni borres datos. Conserva tus respaldos y solicita revisión.');H.waiters.splice(0).forEach(w=>w.reject(e));};
H.idle=()=>{if(H.state==='failed')return Promise.reject(H.error);if(!H.flushing&&!H.dirty.size&&!H.scheduled)return Promise.resolve();return new Promise((resolve,reject)=>H.waiters.push({resolve,reject}));};
H.flush=async()=>{
 if(H.flushing||H.state==='failed')return;H.scheduled=false;if(!H.dirty.size){hide();H.waiters.splice(0).forEach(w=>w.resolve());return;}
 H.flushing=true;show('Guardando en este dispositivo','Espera la confirmación. No cierres ni recargues la pestaña.',true);
 const keys=[...H.dirty];H.dirty.clear();const values=new Map(keys.map(k=>[k,H.cache.has(k)?H.cache.get(k):null]));
 try{await writeEncoded(values,['datos']);
   for(const[k,v]of values){if(v===null)H.committed.delete(k);else H.committed.set(k,v);}H.flushing=false;
   if(H.dirty.size){H.flush();return;}hide();H.waiters.splice(0).forEach(w=>w.resolve());
 }catch(e){fail(e);}
};
const schedule=()=>{if(!H.scheduled&&!H.flushing){H.scheduled=true;queueMicrotask(()=>H.flush());}};
H.storage={
 get length(){return H.cache.size;},key(i){return [...H.cache.keys()][i]??null;},
 getItem(k){k=String(k);return k.startsWith('hotel_')?(H.cache.has(k)?H.cache.get(k):null):native.getItem(k);},
 setItem(k,v){k=String(k);v=String(v);if(!k.startsWith('hotel_')){native.setItem(k,v);return;}if(H.state!=='ready')throw new Error('Almacenamiento no disponible; operación detenida');if(H.cache.get(k)===v)return;H.cache.set(k,v);H.dirty.add(k);schedule();},
 removeItem(k){k=String(k);if(!k.startsWith('hotel_')){native.removeItem(k);return;}if(H.state!=='ready')throw new Error('Almacenamiento no disponible');if(!H.cache.has(k))return;H.cache.delete(k);H.dirty.add(k);schedule();},
 clear(){if(H.state!=='ready')throw new Error('Almacenamiento no disponible');for(const k of H.cache.keys())H.dirty.add(k);H.cache.clear();schedule();}
};
// Ningún aviso que anuncie éxito debe adelantarse al commit de IndexedDB.
const alertNative=window.alert.bind(window);window.alert=function(message){if(H.flushing||H.dirty.size||H.scheduled){H.idle().then(()=>alertNative(message)).catch(()=>{});return;}alertNative(message);};
window.addEventListener('beforeunload',e=>{if(H.flushing||H.dirty.size||H.state==='starting'){e.preventDefault();e.returnValue='';}});
const createDB=()=>new Promise((resolve,reject)=>{const r=indexedDB.open('hotel-datos-v269',2);r.onupgradeneeded=()=>{for(const store of ['datos','origen','meta','archivos'])if(!r.result.objectStoreNames.contains(store))r.result.createObjectStore(store);};r.onsuccess=()=>resolve(r.result);r.onerror=()=>reject(r.error);r.onblocked=()=>show('Otra pestaña está usando el almacenamiento','Cierra las otras pestañas de la app y espera. No borres datos.');});
async function migrate(){
 H.db=await createDB();H.db.onversionchange=()=>{H.db.close();fail(new Error('Otra versión requiere actualizar almacenamiento'));};
 const meta=await readAll('meta');
 if(!meta.has('migrationComplete')){
   const old=snapshot();await writeEncoded(old,['datos','origen'],'migrationComplete');
   const copied=await readAll('datos'),saved=await readAll('origen');
   if(copied.size!==old.size||saved.size!==old.size||[...old].some(([k,v])=>copied.get(k)!==v||saved.get(k)!==v))throw new Error('La copia inicial no coincide; se conservaron los originales');
 }
 const loaded=await readAll('datos'),origin=await readAll('origen');
 if(!meta.has('migrationVerified')){
   if(loaded.size!==origin.size||[...origin].some(([k,v])=>loaded.get(k)!==v))throw new Error('No coincide la copia de origen; se conservaron los datos');
   const t=transaction(['meta'],'readwrite'),d=done(t);t.objectStore('meta').put(new Date().toISOString(),'migrationVerified');await d;
 }
 // Si una versión antigua escribió nuevos datos en localStorage, no sobrescribirlos ni ignorarlos.
 const remains=snapshot();for(const[k,v]of remains){if(!origin.has(k)||origin.get(k)!==v)throw new Error('Hay cambios de una versión anterior. Se conservaron y requieren reconciliación antes de operar');}
 // Solo retirar de localStorage valores idénticos a la copia de origen confirmada.
 for(const[k,v]of remains){if(native.getItem(k)!==v)throw new Error('Los datos cambiaron durante la migración');native.removeItem(k);if(native.getItem(k)!==null)throw new Error('No se pudo liberar el almacenamiento anterior');}
 if(!meta.has('optimization270')){
   show('Optimizando IndexedDB','Guardando imágenes sin duplicados y comprimiendo datos grandes. No cierres esta pestaña.');
   await writeEncoded(loaded,['datos']);await writeEncoded(origin,['origen']);
   const checked=await readAll('datos'),originalChecked=await readAll('origen');
   if(checked.size!==loaded.size||originalChecked.size!==origin.size||[...loaded].some(([k,v])=>checked.get(k)!==v)||[...origin].some(([k,v])=>originalChecked.get(k)!==v))throw new Error('No se verificó la optimización');
   const t=transaction(['meta'],'readwrite'),d=done(t);t.objectStore('meta').put(new Date().toISOString(),'optimization270');await d;
 }
 H.cache=loaded;H.committed=new Map(loaded);H.verified=true;
 if(navigator.storage){try{H.persistent=await navigator.storage.persisted();if(!H.persistent&&navigator.storage.persist)H.persistent=await navigator.storage.persist();}catch(_){}}
 H.state='ready';
 const script=document.createElement('script');script.src=new URL('hotel-app-v2993.js',document.baseURI).href;
 script.onload=()=>{H.idle().then(()=>{hide();const badge=document.createElement('div');badge.id='idb269-ready';badge.textContent='IndexedDB optimizado y verificado';badge.style.cssText='background:#e8f5ed;color:#174f32;padding:8px 12px;margin:8px 0;font:12px Arial;border:1px solid #b9d7c3';const content=document.getElementById('content');if(content)content.insertAdjacentElement('beforebegin',badge);else document.body.appendChild(badge);}).catch(()=>{});};script.onerror=()=>fail(new Error('No se pudo cargar la app; comprueba que subiste todos los archivos'));document.body.appendChild(script);
}
async function boot(){
 if(!window.indexedDB)throw new Error('Este navegador no ofrece IndexedDB');
 if(!navigator.locks)throw new Error('Se requiere Edge, Chrome o Firefox actualizado y la app servida por HTTPS (o localhost)');
 let release;const held=new Promise(r=>release=r);let announced=false;
 const timer=setTimeout(()=>{announced=true;show('La app ya está abierta en otra pestaña','Cierra la otra pestaña de este mismo navegador. Esta pestaña esperará antes de permitir operar.');},1200);
 navigator.locks.request('hotel-v269-exclusive',{mode:'exclusive'},async()=>{clearTimeout(timer);if(announced)show('Preparando almacenamiento','Verificando datos antes de operar.');try{await migrate();}catch(e){fail(e);}await held;}).catch(fail);
 window.addEventListener('pagehide',()=>release(),{once:true});
}
boot().catch(fail);
})();
