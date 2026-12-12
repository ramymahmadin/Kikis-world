var BT=Object.defineProperty,HT=Object.defineProperties;var VT=Object.getOwnPropertyDescriptors;var k0=Object.getOwnPropertySymbols;var zT=Object.prototype.hasOwnProperty,GT=Object.prototype.propertyIsEnumerable;var U0=(n,e,t)=>e in n?BT(n,e,{enumerable:!0,configurable:!0,writable:!0,value:t}):n[e]=t,he=(n,e)=>{for(var t in e||={})zT.call(e,t)&&U0(n,t,e[t]);if(k0)for(var t of k0(e))GT.call(e,t)&&U0(n,t,e[t]);return n},at=(n,e)=>HT(n,VT(e));var nc=[null],Ql=[!1],gs=1,jT=null,_n=Symbol("SIGNAL");function Le(n){let e=nc[0];return nc[0]=n,e}function iu(){return nc[0]}var vs={version:0,lastCleanEpoch:0,dirty:!1,producers:void 0,producersTail:void 0,consumers:void 0,consumersTail:void 0,recomputing:!1,consumerAllowSignalWrites:!1,consumerIsAlwaysLive:!1,kind:"unknown",producerMustRecompute:()=>!1,producerRecomputeValue:()=>{},consumerMarkedDirty:()=>{},consumerOnSignalRead:()=>{}};function _s(n){if(Ql[0])throw new Error("");let e=nc[0];if(e===null)return;e.consumerOnSignalRead(n);let t=e.producersTail;if(t!==void 0&&t.producer===n)return;let i,r=e.recomputing;if(r&&(i=t!==void 0?t.nextProducer:e.producers,i!==void 0&&i.producer===n)){e.producersTail=i,i.lastReadVersion=n.version,i.knownValidAtEpoch=gs;return}let s=n.consumersTail;if(s!==void 0&&s.consumer===e&&(!r||s.knownValidAtEpoch===gs))return;let o=yo(e),a={producer:n,consumer:e,nextProducer:i,prevConsumer:void 0,knownValidAtEpoch:gs,lastReadVersion:n.version,nextConsumer:void 0};e.producersTail=a,t!==void 0?t.nextProducer=a:e.producers=a,o&&z0(n,a)}function B0(){gs++}function ic(n){if(!(yo(n)&&!n.dirty)&&!(!n.dirty&&n.lastCleanEpoch===gs)){if(!n.producerMustRecompute(n)&&!rc(n)){nu(n);return}n.producerRecomputeValue(n),nu(n)}}function Tp(n){if(n.consumers===void 0)return;let e=Ql[0];Ql[0]=!0;try{for(let t=n.consumers;t!==void 0;t=t.nextConsumer){let i=t.consumer;i.dirty||WT(i)}}finally{Ql[0]=e}}function Cp(){return nc[0]?.consumerAllowSignalWrites!==!1}function WT(n){n.dirty=!0,Tp(n),n.consumerMarkedDirty?.(n)}function nu(n){n.dirty=!1,n.lastCleanEpoch=gs}function Es(n){return n&&H0(n),Le(n)}function H0(n){if(n.producersTail?.knownValidAtEpoch===gs){let e=n.producers;for(;e!==void 0;)e.knownValidAtEpoch=null,e=e.nextProducer}n.producersTail=void 0,n.recomputing=!0}function go(n,e){Le(e),n&&V0(n)}function V0(n){n.recomputing=!1;let e=n.producersTail,t=e!==void 0?e.nextProducer:n.producers;if(t!==void 0){if(yo(n))do t=Dp(t);while(t!==void 0);e!==void 0?e.nextProducer=void 0:n.producers=void 0}}function rc(n){for(let e=n.producers;e!==void 0;e=e.nextProducer){let t=e.producer,i=e.lastReadVersion;if(i!==t.version||(ic(t),i!==t.version))return!0}return!1}function xs(n){if(yo(n)){let e=n.producers;for(;e!==void 0;)e=Dp(e)}n.producers=void 0,n.producersTail=void 0,n.consumers=void 0,n.consumersTail=void 0}function z0(n,e){let t=n.consumersTail,i=yo(n);if(t!==void 0?(e.nextConsumer=t.nextConsumer,t.nextConsumer=e):(e.nextConsumer=void 0,n.consumers=e),e.prevConsumer=t,n.consumersTail=e,!i)for(let r=n.producers;r!==void 0;r=r.nextProducer)z0(r.producer,r)}function Dp(n){let e=n.producer,t=n.nextProducer,i=n.nextConsumer,r=n.prevConsumer;if(n.nextConsumer=void 0,n.prevConsumer=void 0,i!==void 0?i.prevConsumer=r:e.consumersTail=r,r!==void 0)r.nextConsumer=i;else if(e.consumers=i,!yo(e)){let s=e.producers;for(;s!==void 0;)s=Dp(s)}return t}function yo(n){return n.consumerIsAlwaysLive||n.consumers!==void 0}function ru(n){jT?.(n)}function su(n,e){return Object.is(n,e)}function sc(n,e){let t=Object.create($T);t.computation=n,e!==void 0&&(t.equal=e);let i=()=>{if(ic(t),_s(t),t.value===ys)throw t.error;return t.value};return i[_n]=t,ru(t),i}var eu=Symbol("UNSET"),tu=Symbol("COMPUTING"),ys=Symbol("ERRORED"),$T=at(he({},vs),{value:eu,dirty:!0,error:null,equal:su,kind:"computed",producerMustRecompute(n){return n.value===eu||n.value===tu},producerRecomputeValue(n){if(n.value===tu)throw new Error("");let e=n.value;n.value=tu;let t=Es(n),i,r=!1;try{i=n.computation(),Le(null),r=e!==eu&&e!==ys&&i!==ys&&n.equal(e,i),n.error=null}catch(s){i=ys,n.error=s}finally{go(n,t)}if(r){n.value=e;return}n.value=i,n.version++}});function qT(){throw new Error}var G0=qT;function j0(n){G0(n)}function Ip(n){G0=n}var XT=null;function Ap(n,e){let t=Object.create(oc);t.value=n,e!==void 0&&(t.equal=e);let i=()=>W0(t);return i[_n]=t,ru(t),[i,o=>Ss(t,o),o=>Rp(t,o)]}function W0(n){return _s(n),n.value}function Ss(n,e){Cp()||j0(n),n.equal(n.value,e)||(n.value=e,YT(n))}function Rp(n,e){Cp()||j0(n),Ss(n,e(n.value))}var oc=at(he({},vs),{equal:su,value:void 0,kind:"signal"});function YT(n){n.version++,B0(),Tp(n),XT?.(n)}var Np=at(he({},vs),{consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,dirty:!0,kind:"effect"});function Pp(n){if(n.dirty=!1,n.version>0&&!rc(n))return;n.version++;let e=Es(n);try{n.cleanup(),n.fn()}finally{go(n,e)}}var Op=[void 0];function ou(){return Op[0]}function zi(n){let e=Op[0];return Op[0]=n,e}var $0=Symbol("NotFound");function vo(n){return n===$0||n?.name==="\u0275NotFound"}function q0(n){let e=Le(null);try{return n()}finally{Le(e)}}function qe(n){return typeof n=="function"}function _o(n){let t=n(i=>{Error.call(i),i.stack=new Error().stack});return t.prototype=Object.create(Error.prototype),t.prototype.constructor=t,t}var au=_o(n=>function(t){n(this),this.message=t?`${t.length} errors occurred during unsubscription:
${t.map((i,r)=>`${r+1}) ${i.toString()}`).join(`
  `)}`:"",this.name="UnsubscriptionError",this.errors=t});function ac(n,e){if(n){let t=n.indexOf(e);0<=t&&n.splice(t,1)}}var ln=class n{constructor(e){this.initialTeardown=e,this.closed=!1,this._parentage=null,this._finalizers=null}unsubscribe(){let e;if(!this.closed){this.closed=!0;let{_parentage:t}=this;if(t)if(this._parentage=null,Array.isArray(t))for(let s of t)s.remove(this);else t.remove(this);let{initialTeardown:i}=this;if(qe(i))try{i()}catch(s){e=s instanceof au?s.errors:[s]}let{_finalizers:r}=this;if(r){this._finalizers=null;for(let s of r)try{X0(s)}catch(o){e=e??[],o instanceof au?e=[...e,...o.errors]:e.push(o)}}if(e)throw new au(e)}}add(e){var t;if(e&&e!==this)if(this.closed)X0(e);else{if(e instanceof n){if(e.closed||e._hasParent(this))return;e._addParent(this)}(this._finalizers=(t=this._finalizers)!==null&&t!==void 0?t:[]).push(e)}}_hasParent(e){let{_parentage:t}=this;return t===e||Array.isArray(t)&&t.includes(e)}_addParent(e){let{_parentage:t}=this;this._parentage=Array.isArray(t)?(t.push(e),t):t?[t,e]:e}_removeParent(e){let{_parentage:t}=this;t===e?this._parentage=null:Array.isArray(t)&&ac(t,e)}remove(e){let{_finalizers:t}=this;t&&ac(t,e),e instanceof n&&e._removeParent(this)}};ln.EMPTY=(()=>{let n=new ln;return n.closed=!0,n})();var Lp=ln.EMPTY;function cu(n){return n instanceof ln||n&&"closed"in n&&qe(n.remove)&&qe(n.add)&&qe(n.unsubscribe)}function X0(n){qe(n)?n():n.unsubscribe()}var Si={onUnhandledError:null,onStoppedNotification:null,Promise:void 0,useDeprecatedSynchronousErrorHandling:!1,useDeprecatedNextContext:!1};var Eo={setTimeout(n,e,...t){let{delegate:i}=Eo;return i?.setTimeout?i.setTimeout(n,e,...t):setTimeout(n,e,...t)},clearTimeout(n){let{delegate:e}=Eo;return(e?.clearTimeout||clearTimeout)(n)},delegate:void 0};function lu(n){Eo.setTimeout(()=>{let{onUnhandledError:e}=Si;if(e)e(n);else throw n})}function cc(){}var Y0=Fp("C",void 0,void 0);function Z0(n){return Fp("E",void 0,n)}function K0(n){return Fp("N",n,void 0)}function Fp(n,e,t){return{kind:n,value:e,error:t}}var Ms=null;function xo(n){if(Si.useDeprecatedSynchronousErrorHandling){let e=!Ms;if(e&&(Ms={errorThrown:!1,error:null}),n(),e){let{errorThrown:t,error:i}=Ms;if(Ms=null,t)throw i}}else n()}function J0(n){Si.useDeprecatedSynchronousErrorHandling&&Ms&&(Ms.errorThrown=!0,Ms.error=n)}var bs=class extends ln{constructor(e){super(),this.isStopped=!1,e?(this.destination=e,cu(e)&&e.add(this)):this.destination=JT}static create(e,t,i){return new So(e,t,i)}next(e){this.isStopped?Up(K0(e),this):this._next(e)}error(e){this.isStopped?Up(Z0(e),this):(this.isStopped=!0,this._error(e))}complete(){this.isStopped?Up(Y0,this):(this.isStopped=!0,this._complete())}unsubscribe(){this.closed||(this.isStopped=!0,super.unsubscribe(),this.destination=null)}_next(e){this.destination.next(e)}_error(e){try{this.destination.error(e)}finally{this.unsubscribe()}}_complete(){try{this.destination.complete()}finally{this.unsubscribe()}}},ZT=Function.prototype.bind;function kp(n,e){return ZT.call(n,e)}var Bp=class{constructor(e){this.partialObserver=e}next(e){let{partialObserver:t}=this;if(t.next)try{t.next(e)}catch(i){uu(i)}}error(e){let{partialObserver:t}=this;if(t.error)try{t.error(e)}catch(i){uu(i)}else uu(e)}complete(){let{partialObserver:e}=this;if(e.complete)try{e.complete()}catch(t){uu(t)}}},So=class extends bs{constructor(e,t,i){super();let r;if(qe(e)||!e)r={next:e??void 0,error:t??void 0,complete:i??void 0};else{let s;this&&Si.useDeprecatedNextContext?(s=Object.create(e),s.unsubscribe=()=>this.unsubscribe(),r={next:e.next&&kp(e.next,s),error:e.error&&kp(e.error,s),complete:e.complete&&kp(e.complete,s)}):r=e}this.destination=new Bp(r)}};function uu(n){Si.useDeprecatedSynchronousErrorHandling?J0(n):lu(n)}function KT(n){throw n}function Up(n,e){let{onStoppedNotification:t}=Si;t&&Eo.setTimeout(()=>t(n,e))}var JT={closed:!0,next:cc,error:KT,complete:cc};var Mo=typeof Symbol=="function"&&Symbol.observable||"@@observable";function Mi(n){return n}function du(...n){return Hp(n)}function Hp(n){return n.length===0?Mi:n.length===1?n[0]:function(t){return n.reduce((i,r)=>r(i),t)}}var rt=class n{constructor(e){e&&(this._subscribe=e)}lift(e){let t=new n;return t.source=this,t.operator=e,t}subscribe(e,t,i){let r=eC(e)?e:new So(e,t,i);return xo(()=>{let{operator:s,source:o}=this;r.add(s?s.call(r,o):o?this._subscribe(r):this._trySubscribe(r))}),r}_trySubscribe(e){try{return this._subscribe(e)}catch(t){e.error(t)}}forEach(e,t){return t=Q0(t),new t((i,r)=>{let s=new So({next:o=>{try{e(o)}catch(a){r(a),s.unsubscribe()}},error:r,complete:i});this.subscribe(s)})}_subscribe(e){var t;return(t=this.source)===null||t===void 0?void 0:t.subscribe(e)}[Mo](){return this}pipe(...e){return Hp(e)(this)}toPromise(e){return e=Q0(e),new e((t,i)=>{let r;this.subscribe(s=>r=s,s=>i(s),()=>t(r))})}};rt.create=n=>new rt(n);function Q0(n){var e;return(e=n??Si.Promise)!==null&&e!==void 0?e:Promise}function QT(n){return n&&qe(n.next)&&qe(n.error)&&qe(n.complete)}function eC(n){return n&&n instanceof bs||QT(n)&&cu(n)}function tC(n){return qe(n?.lift)}function gt(n){return e=>{if(tC(e))return e.lift(function(t){try{return n(t,this)}catch(i){this.error(i)}});throw new TypeError("Unable to lift unknown Observable type")}}function St(n,e,t,i,r){return new Vp(n,e,t,i,r)}var Vp=class extends bs{constructor(e,t,i,r,s,o){super(e),this.onFinalize=s,this.shouldUnsubscribe=o,this._next=t?function(a){try{t(a)}catch(c){e.error(c)}}:super._next,this._error=r?function(a){try{r(a)}catch(c){e.error(c)}finally{this.unsubscribe()}}:super._error,this._complete=i?function(){try{i()}catch(a){e.error(a)}finally{this.unsubscribe()}}:super._complete}unsubscribe(){var e;if(!this.shouldUnsubscribe||this.shouldUnsubscribe()){let{closed:t}=this;super.unsubscribe(),!t&&((e=this.onFinalize)===null||e===void 0||e.call(this))}}};var e_=_o(n=>function(){n(this),this.name="ObjectUnsubscribedError",this.message="object unsubscribed"});var zt=class extends rt{constructor(){super(),this.closed=!1,this.currentObservers=null,this.observers=[],this.isStopped=!1,this.hasError=!1,this.thrownError=null}lift(e){let t=new fu(this,this);return t.operator=e,t}_throwIfClosed(){if(this.closed)throw new e_}next(e){xo(()=>{if(this._throwIfClosed(),!this.isStopped){this.currentObservers||(this.currentObservers=Array.from(this.observers));for(let t of this.currentObservers)t.next(e)}})}error(e){xo(()=>{if(this._throwIfClosed(),!this.isStopped){this.hasError=this.isStopped=!0,this.thrownError=e;let{observers:t}=this;for(;t.length;)t.shift().error(e)}})}complete(){xo(()=>{if(this._throwIfClosed(),!this.isStopped){this.isStopped=!0;let{observers:e}=this;for(;e.length;)e.shift().complete()}})}unsubscribe(){this.isStopped=this.closed=!0,this.observers=this.currentObservers=null}get observed(){var e;return((e=this.observers)===null||e===void 0?void 0:e.length)>0}_trySubscribe(e){return this._throwIfClosed(),super._trySubscribe(e)}_subscribe(e){return this._throwIfClosed(),this._checkFinalizedStatuses(e),this._innerSubscribe(e)}_innerSubscribe(e){let{hasError:t,isStopped:i,observers:r}=this;return t||i?Lp:(this.currentObservers=null,r.push(e),new ln(()=>{this.currentObservers=null,ac(r,e)}))}_checkFinalizedStatuses(e){let{hasError:t,thrownError:i,isStopped:r}=this;t?e.error(i):r&&e.complete()}asObservable(){let e=new rt;return e.source=this,e}};zt.create=(n,e)=>new fu(n,e);var fu=class extends zt{constructor(e,t){super(),this.destination=e,this.source=t}next(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.next)===null||i===void 0||i.call(t,e)}error(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.error)===null||i===void 0||i.call(t,e)}complete(){var e,t;(t=(e=this.destination)===null||e===void 0?void 0:e.complete)===null||t===void 0||t.call(e)}_subscribe(e){var t,i;return(i=(t=this.source)===null||t===void 0?void 0:t.subscribe(e))!==null&&i!==void 0?i:Lp}};var un=class extends zt{constructor(e){super(),this._value=e}get value(){return this.getValue()}_subscribe(e){let t=super._subscribe(e);return!t.closed&&e.next(this._value),t}getValue(){let{hasError:e,thrownError:t,_value:i}=this;if(e)throw t;return this._throwIfClosed(),i}next(e){super.next(this._value=e)}};var dn=new rt(n=>n.complete());function t_(n){return n&&qe(n.schedule)}function n_(n){return n[n.length-1]}function i_(n){return qe(n_(n))?n.pop():void 0}function Or(n){return t_(n_(n))?n.pop():void 0}function s_(n,e,t,i){function r(s){return s instanceof t?s:new t(function(o){o(s)})}return new(t||(t=Promise))(function(s,o){function a(u){try{l(i.next(u))}catch(d){o(d)}}function c(u){try{l(i.throw(u))}catch(d){o(d)}}function l(u){u.done?s(u.value):r(u.value).then(a,c)}l((i=i.apply(n,e||[])).next())})}function r_(n){var e=typeof Symbol=="function"&&Symbol.iterator,t=e&&n[e],i=0;if(t)return t.call(n);if(n&&typeof n.length=="number")return{next:function(){return n&&i>=n.length&&(n=void 0),{value:n&&n[i++],done:!n}}};throw new TypeError(e?"Object is not iterable.":"Symbol.iterator is not defined.")}function ws(n){return this instanceof ws?(this.v=n,this):new ws(n)}function o_(n,e,t){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var i=t.apply(n,e||[]),r,s=[];return r=Object.create((typeof AsyncIterator=="function"?AsyncIterator:Object).prototype),a("next"),a("throw"),a("return",o),r[Symbol.asyncIterator]=function(){return this},r;function o(h){return function(g){return Promise.resolve(g).then(h,d)}}function a(h,g){i[h]&&(r[h]=function(E){return new Promise(function(p,m){s.push([h,E,p,m])>1||c(h,E)})},g&&(r[h]=g(r[h])))}function c(h,g){try{l(i[h](g))}catch(E){f(s[0][3],E)}}function l(h){h.value instanceof ws?Promise.resolve(h.value.v).then(u,d):f(s[0][2],h)}function u(h){c("next",h)}function d(h){c("throw",h)}function f(h,g){h(g),s.shift(),s.length&&c(s[0][0],s[0][1])}}function a_(n){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var e=n[Symbol.asyncIterator],t;return e?e.call(n):(n=typeof r_=="function"?r_(n):n[Symbol.iterator](),t={},i("next"),i("throw"),i("return"),t[Symbol.asyncIterator]=function(){return this},t);function i(s){t[s]=n[s]&&function(o){return new Promise(function(a,c){o=n[s](o),r(a,c,o.done,o.value)})}}function r(s,o,a,c){Promise.resolve(c).then(function(l){s({value:l,done:a})},o)}}var hu=(n=>n&&typeof n.length=="number"&&typeof n!="function");function pu(n){return qe(n?.then)}function mu(n){return qe(n[Mo])}function gu(n){return Symbol.asyncIterator&&qe(n?.[Symbol.asyncIterator])}function yu(n){return new TypeError(`You provided ${n!==null&&typeof n=="object"?"an invalid object":`'${n}'`} where a stream was expected. You can provide an Observable, Promise, ReadableStream, Array, AsyncIterable, or Iterable.`)}function nC(){return typeof Symbol!="function"||!Symbol.iterator?"@@iterator":Symbol.iterator}var vu=nC();function _u(n){return qe(n?.[vu])}function Eu(n){return o_(this,arguments,function*(){let t=n.getReader();try{for(;;){let{value:i,done:r}=yield ws(t.read());if(r)return yield ws(void 0);yield yield ws(i)}}finally{t.releaseLock()}})}function xu(n){return qe(n?.getReader)}function en(n){if(n instanceof rt)return n;if(n!=null){if(mu(n))return iC(n);if(hu(n))return rC(n);if(pu(n))return sC(n);if(gu(n))return c_(n);if(_u(n))return oC(n);if(xu(n))return aC(n)}throw yu(n)}function iC(n){return new rt(e=>{let t=n[Mo]();if(qe(t.subscribe))return t.subscribe(e);throw new TypeError("Provided object does not correctly implement Symbol.observable")})}function rC(n){return new rt(e=>{for(let t=0;t<n.length&&!e.closed;t++)e.next(n[t]);e.complete()})}function sC(n){return new rt(e=>{n.then(t=>{e.closed||(e.next(t),e.complete())},t=>e.error(t)).then(null,lu)})}function oC(n){return new rt(e=>{for(let t of n)if(e.next(t),e.closed)return;e.complete()})}function c_(n){return new rt(e=>{cC(n,e).catch(t=>e.error(t))})}function aC(n){return c_(Eu(n))}function cC(n,e){var t,i,r,s;return s_(this,void 0,void 0,function*(){try{for(t=a_(n);i=yield t.next(),!i.done;){let o=i.value;if(e.next(o),e.closed)return}}catch(o){r={error:o}}finally{try{i&&!i.done&&(s=t.return)&&(yield s.call(t))}finally{if(r)throw r.error}}e.complete()})}function Hn(n,e,t,i=0,r=!1){let s=e.schedule(function(){t(),r?n.add(this.schedule(null,i)):this.unsubscribe()},i);if(n.add(s),!r)return s}function Su(n,e=0){return gt((t,i)=>{t.subscribe(St(i,r=>Hn(i,n,()=>i.next(r),e),()=>Hn(i,n,()=>i.complete(),e),r=>Hn(i,n,()=>i.error(r),e)))})}function Mu(n,e=0){return gt((t,i)=>{i.add(n.schedule(()=>t.subscribe(i),e))})}function l_(n,e){return en(n).pipe(Mu(e),Su(e))}function u_(n,e){return en(n).pipe(Mu(e),Su(e))}function d_(n,e){return new rt(t=>{let i=0;return e.schedule(function(){i===n.length?t.complete():(t.next(n[i++]),t.closed||this.schedule())})})}function f_(n,e){return new rt(t=>{let i;return Hn(t,e,()=>{i=n[vu](),Hn(t,e,()=>{let r,s;try{({value:r,done:s}=i.next())}catch(o){t.error(o);return}s?t.complete():t.next(r)},0,!0)}),()=>qe(i?.return)&&i.return()})}function bu(n,e){if(!n)throw new Error("Iterable cannot be null");return new rt(t=>{Hn(t,e,()=>{let i=n[Symbol.asyncIterator]();Hn(t,e,()=>{i.next().then(r=>{r.done?t.complete():t.next(r.value)})},0,!0)})})}function h_(n,e){return bu(Eu(n),e)}function p_(n,e){if(n!=null){if(mu(n))return l_(n,e);if(hu(n))return d_(n,e);if(pu(n))return u_(n,e);if(gu(n))return bu(n,e);if(_u(n))return f_(n,e);if(xu(n))return h_(n,e)}throw yu(n)}function Gt(n,e){return e?p_(n,e):en(n)}function Qe(...n){let e=Or(n);return Gt(n,e)}function zp(n,e){let t=qe(n)?n:()=>n,i=r=>r.error(t());return new rt(e?r=>e.schedule(i,0,r):i)}function wu(n){return!!n&&(n instanceof rt||qe(n.lift)&&qe(n.subscribe))}var Ts=_o(n=>function(){n(this),this.name="EmptyError",this.message="no elements in sequence"});function kt(n,e){return gt((t,i)=>{let r=0;t.subscribe(St(i,s=>{i.next(n.call(e,s,r++))}))})}var{isArray:lC}=Array;function uC(n,e){return lC(e)?n(...e):n(e)}function m_(n){return kt(e=>uC(n,e))}var{isArray:dC}=Array,{getPrototypeOf:fC,prototype:hC,keys:pC}=Object;function g_(n){if(n.length===1){let e=n[0];if(dC(e))return{args:e,keys:null};if(mC(e)){let t=pC(e);return{args:t.map(i=>e[i]),keys:t}}}return{args:n,keys:null}}function mC(n){return n&&typeof n=="object"&&fC(n)===hC}function y_(n,e){return n.reduce((t,i,r)=>(t[i]=e[r],t),{})}function Tu(...n){let e=Or(n),t=i_(n),{args:i,keys:r}=g_(n);if(i.length===0)return Gt([],e);let s=new rt(gC(i,e,r?o=>y_(r,o):Mi));return t?s.pipe(m_(t)):s}function gC(n,e,t=Mi){return i=>{v_(e,()=>{let{length:r}=n,s=new Array(r),o=r,a=r;for(let c=0;c<r;c++)v_(e,()=>{let l=Gt(n[c],e),u=!1;l.subscribe(St(i,d=>{s[c]=d,u||(u=!0,a--),a||i.next(t(s.slice()))},()=>{--o||i.complete()}))},i)},i)}}function v_(n,e,t){n?Hn(t,n,e):e()}function __(n,e,t,i,r,s,o,a){let c=[],l=0,u=0,d=!1,f=()=>{d&&!c.length&&!l&&e.complete()},h=E=>l<i?g(E):c.push(E),g=E=>{s&&e.next(E),l++;let p=!1;en(t(E,u++)).subscribe(St(e,m=>{r?.(m),s?h(m):e.next(m)},()=>{p=!0},void 0,()=>{if(p)try{for(l--;c.length&&l<i;){let m=c.shift();o?Hn(e,o,()=>g(m)):g(m)}f()}catch(m){e.error(m)}}))};return n.subscribe(St(e,h,()=>{d=!0,f()})),()=>{a?.()}}function Cn(n,e,t=1/0){return qe(e)?Cn((i,r)=>kt((s,o)=>e(i,s,r,o))(en(n(i,r))),t):(typeof e=="number"&&(t=e),gt((i,r)=>__(i,r,n,t)))}function E_(n=1/0){return Cn(Mi,n)}function x_(){return E_(1)}function bo(...n){return x_()(Gt(n,Or(n)))}function lc(n){return new rt(e=>{en(n()).subscribe(e)})}function cr(n,e){return gt((t,i)=>{let r=0;t.subscribe(St(i,s=>n.call(e,s,r++)&&i.next(s)))})}function wo(n){return gt((e,t)=>{let i=null,r=!1,s;i=e.subscribe(St(t,void 0,void 0,o=>{s=en(n(o,wo(n)(e))),i?(i.unsubscribe(),i=null,s.subscribe(t)):r=!0})),r&&(i.unsubscribe(),i=null,s.subscribe(t))})}function Cu(n,e){return qe(e)?Cn(n,e,1):Cn(n,1)}function S_(n){return gt((e,t)=>{let i=!1;e.subscribe(St(t,r=>{i=!0,t.next(r)},()=>{i||t.next(n),t.complete()}))})}function Lr(n){return n<=0?()=>dn:gt((e,t)=>{let i=0;e.subscribe(St(t,r=>{++i<=n&&(t.next(r),n<=i&&t.complete())}))})}function M_(n=yC){return gt((e,t)=>{let i=!1;e.subscribe(St(t,r=>{i=!0,t.next(r)},()=>i?t.complete():t.error(n())))})}function yC(){return new Ts}function Gp(n){return gt((e,t)=>{try{e.subscribe(t)}finally{t.add(n)}})}function lr(n,e){let t=arguments.length>=2;return i=>i.pipe(n?cr((r,s)=>n(r,s,i)):Mi,Lr(1),t?S_(e):M_(()=>new Ts))}function Du(n){return n<=0?()=>dn:gt((e,t)=>{let i=[];e.subscribe(St(t,r=>{i.push(r),n<i.length&&i.shift()},()=>{for(let r of i)t.next(r);t.complete()},void 0,()=>{i=null}))})}function jp(...n){let e=Or(n);return gt((t,i)=>{(e?bo(n,t,e):bo(n,t)).subscribe(i)})}function Vn(n,e){return gt((t,i)=>{let r=null,s=0,o=!1,a=()=>o&&!r&&i.complete();t.subscribe(St(i,c=>{r?.unsubscribe();let l=0,u=s++;en(n(c,u)).subscribe(r=St(i,d=>i.next(e?e(c,d,u,l++):d),()=>{r=null,a()}))},()=>{o=!0,a()}))})}function uc(n){return gt((e,t)=>{en(n).subscribe(St(t,()=>t.complete(),cc)),!t.closed&&e.subscribe(t)})}function ci(n,e,t){let i=qe(n)||e||t?{next:n,error:e,complete:t}:n;return i?gt((r,s)=>{var o;(o=i.subscribe)===null||o===void 0||o.call(i);let a=!0;r.subscribe(St(s,c=>{var l;(l=i.next)===null||l===void 0||l.call(i,c),s.next(c)},()=>{var c;a=!1,(c=i.complete)===null||c===void 0||c.call(i),s.complete()},c=>{var l;a=!1,(l=i.error)===null||l===void 0||l.call(i,c),s.error(c)},()=>{var c,l;a&&((c=i.unsubscribe)===null||c===void 0||c.call(i)),(l=i.finalize)===null||l===void 0||l.call(i)}))}):Mi}var Ce=class extends Error{code;constructor(e,t){super(Do(e,t)),this.code=e}};function vC(n){return`NG0${Math.abs(n)}`}function Do(n,e){return`${vC(n)}${e?": "+e:""}`}function yt(n){for(let e in n)if(n[e]===yt)return e;throw Error("")}function pc(n){if(typeof n=="string")return n;if(Array.isArray(n))return`[${n.map(pc).join(", ")}]`;if(n==null)return""+n;let e=n.overriddenName||n.name;if(e)return`${e}`;let t=n.toString();if(t==null)return""+t;let i=t.indexOf(`
`);return i>=0?t.slice(0,i):t}function sm(n,e){return n?e?`${n} ${e}`:n:e||""}var _C=yt({__forward_ref__:yt});function Fu(n){return n.__forward_ref__=Fu,n}function Zn(n){return D_(n)?n():n}function D_(n){return typeof n=="function"&&Object.hasOwn(n,_C)&&n.__forward_ref__===Fu}function ct(n){return{token:n.token,providedIn:n.providedIn||null,factory:n.factory,value:void 0}}function mc(n){return EC(n,ku)}function om(n){return mc(n)!==null}function EC(n,e){return Object.hasOwn(n,e)&&n[e]||null}function xC(n){let e=n?.[ku]??null;return e||null}function $p(n){return n&&Object.hasOwn(n,Au)?n[Au]:null}var ku=yt({\u0275prov:yt}),Au=yt({\u0275inj:yt}),Fe=class{_desc;ngMetadataName="InjectionToken";\u0275prov;constructor(e,t){this._desc=e,this.\u0275prov=void 0,typeof t=="number"?this.__NG_ELEMENT_ID__=t:t!==void 0&&(this.\u0275prov=ct({token:this,providedIn:t.providedIn||"root",factory:t.factory}))}get multi(){return this}toString(){return`InjectionToken ${this._desc}`}};function am(n){return n&&!!n.\u0275providers}var cm=yt({\u0275cmp:yt}),lm=yt({\u0275dir:yt}),um=yt({\u0275pipe:yt}),dm=yt({\u0275mod:yt}),qp=yt({\u0275fac:yt}),Ns=yt({__NG_ELEMENT_ID__:yt}),b_=yt({__NG_ENV_ID__:yt});function I_(n){return Bu(n,"@NgModule"),n[dm]||null}function Ps(n){return Bu(n,"@Component"),n[cm]||null}function Uu(n){return Bu(n,"@Directive"),n[lm]||null}function A_(n){return Bu(n,"@Pipe"),n[um]||null}function Bu(n,e){if(n==null)throw new Ce(-919,!1)}function R_(n){return typeof n=="string"?n:n==null?"":String(n)}var N_=yt({ngErrorCode:yt}),SC=yt({ngErrorMessage:yt}),MC=yt({ngTokenPath:yt});function fm(n,e){return P_("",-200,e)}function Hu(n,e){throw new Ce(-201,!1)}function P_(n,e,t){let i=new Ce(e,n);return i[N_]=e,i[SC]=n,t&&(i[MC]=t),i}function bC(n){return n[N_]}var Xp;function O_(){return Xp}function Dn(n){let e=Xp;return Xp=n,e}function hm(n,e,t){let i=mc(n);if(i&&i.providedIn=="root")return i.value===void 0?i.value=i.factory():i.value;if(t&8)return null;if(e!==void 0)return e;Hu(n,"")}var Os=globalThis;var wC={},Cs=wC,TC="__NG_DI_FLAG__",Yp=class{injector;constructor(e){this.injector=e}retrieve(e,t){let i=Ds(t)||0;try{return this.injector.get(e,i&8?null:Cs,i)}catch(r){if(vo(r))return r;throw r}}};function CC(n,e=0){let t=ou();if(t===void 0)throw new Ce(-203,!1);if(t===null)return hm(n,void 0,e);{let i=DC(e),r=t.retrieve(n,i);if(vo(r)){if(i.optional)return null;throw r}return r}}function Ze(n,e=0){return(O_()||CC)(Zn(n),e)}function ae(n,e){return Ze(n,Ds(e))}function Ds(n){return typeof n>"u"||typeof n=="number"?n:0|(n.optional&&8)|(n.host&&1)|(n.self&&2)|(n.skipSelf&&4)}function DC(n){return{optional:!!(n&8),host:!!(n&1),self:!!(n&2),skipSelf:!!(n&4)}}function Zp(n){let e=[];for(let t=0;t<n.length;t++){let i=Zn(n[t]);if(Array.isArray(i)){if(i.length===0)throw new Ce(900,!1);let r,s=0;for(let o=0;o<i.length;o++){let a=i[o],c=IC(a);typeof c=="number"?c===-1?r=a.token:s|=c:r=a}e.push(Ze(r,s))}else e.push(Ze(i))}return e}function IC(n){return n[TC]}function Is(n,e){let t=Object.hasOwn(n,qp);return t?n[qp]:null}function L_(n,e,t){if(n.length!==e.length)return!1;for(let i=0;i<n.length;i++){let r=n[i],s=e[i];if(t&&(r=t(r),s=t(s)),s!==r)return!1}return!0}function F_(n){return n.flat(Number.POSITIVE_INFINITY)}function Vu(n,e){n.forEach(t=>Array.isArray(t)?Vu(t,e):e(t))}function pm(n,e,t){e>=n.length?n.push(t):n.splice(e,0,t)}function gc(n,e){return e>=n.length-1?n.pop():n.splice(e,1)[0]}function k_(n,e,t,i){let r=n.length;if(r==e)n.push(t,i);else if(r===1)n.push(i,n[0]),n[0]=t;else{for(r--,n.push(n[r-1],n[r]);r>e;){let s=r-2;n[r]=n[s],r--}n[e]=t,n[e+1]=i}}function U_(n,e,t){let i=Io(n,e);return i>=0?n[i|1]=t:(i=~i,k_(n,i,e,t)),i}function zu(n,e){let t=Io(n,e);if(t>=0)return n[t|1]}function Io(n,e){return AC(n,e,1)}function AC(n,e,t){let i=0,r=n.length>>t;for(;r!==i;){let s=i+(r-i>>1),o=n[s<<t];if(e===o)return s<<t;o>e?r=s:i=s+1}return~(r<<t)}var Ls={},dr=[],Ao=new Fe(""),mm=new Fe("",-1),gm=new Fe(""),Co=class{get(e,t=Cs){if(t===Cs){let r=P_("",-201);throw r.name="\u0275NotFound",r}return t}};function Fr(n){return{\u0275providers:n}}function B_(n){return Fr([{provide:Ao,multi:!0,useValue:n}])}function H_(...n){return{\u0275providers:ym(!0,n),\u0275fromNgModule:!0}}function ym(n,...e){let t=[],i=new Set,r,s=o=>{t.push(o)};return Vu(e,o=>{let a=o;Ru(a,s,[],i)&&(r||=[],r.push(a))}),r!==void 0&&V_(r,s),t}function V_(n,e){for(let t=0;t<n.length;t++){let{ngModule:i,providers:r}=n[t];vm(r,s=>{e(s,i)})}}function Ru(n,e,t,i){if(n=Zn(n),!n)return!1;let r=null,s=$p(n),o=!s&&Ps(n);if(!s&&!o){let c=n.ngModule;if(s=$p(c),s)r=c;else return!1}else{if(o&&!o.standalone)return!1;r=n}let a=i.has(r);if(o){if(a)return!1;if(i.add(r),o.dependencies){let c=typeof o.dependencies=="function"?o.dependencies():o.dependencies;for(let l of c)Ru(l,e,t,i)}}else if(s){if(s.imports!=null&&!a){i.add(r);let l;Vu(s.imports,u=>{Ru(u,e,t,i)&&(l||=[],l.push(u))}),l!==void 0&&V_(l,e)}if(!a){let l=Is(r)||(()=>new r);e({provide:r,useFactory:l,deps:dr},r),e({provide:gm,useValue:r,multi:!0},r),e({provide:Ao,useValue:()=>Ze(r),multi:!0},r)}let c=s.providers;if(c!=null&&!a){let l=n;vm(c,u=>{e(u,l)})}}else return!1;return r!==n&&n.providers!==void 0}function vm(n,e){for(let t of n)am(t)&&(t=t.\u0275providers),Array.isArray(t)?vm(t,e):e(t)}var RC=yt({provide:String,useValue:yt});function z_(n){return n!==null&&typeof n=="object"&&RC in n}function NC(n){return!!(n&&n.useExisting)}function PC(n){return!!(n&&n.useFactory)}function Nu(n){return typeof n=="function"}var yc=new Fe(""),Iu={},w_={},Wp;function vc(){return Wp===void 0&&(Wp=new Co),Wp}var fn=class{},As=class extends fn{parent;source;scopes;records=new Map;_ngOnDestroyHooks=new Set;_onDestroyHooks=[];get destroyed(){return this._destroyed}_destroyed=!1;injectorDefTypes;constructor(e,t,i,r){super(),this.parent=t,this.source=i,this.scopes=r,Jp(e,o=>this.processProvider(o)),this.records.set(mm,To(void 0,this)),r.has("environment")&&this.records.set(fn,To(void 0,this));let s=this.records.get(yc);s!=null&&typeof s.value=="string"&&this.scopes.add(s.value),this.injectorDefTypes=new Set(this.get(gm,dr,{self:!0}))}retrieve(e,t){let i=Ds(t)||0;try{return this.get(e,Cs,i)}catch(r){if(vo(r))return r;throw r}}destroy(){dc(this),this._destroyed=!0;let e=Le(null);try{for(let i of this._ngOnDestroyHooks)i.ngOnDestroy();let t=this._onDestroyHooks;this._onDestroyHooks=[];for(let i of t)i()}finally{this.records.clear(),this._ngOnDestroyHooks.clear(),this.injectorDefTypes.clear(),Le(e)}}onDestroy(e){return dc(this),this._onDestroyHooks.push(e),()=>this.removeOnDestroy(e)}runInContext(e){dc(this);let t=zi(this),i=Dn(void 0),r;try{return e()}finally{zi(t),Dn(i)}}get(e,t=Cs,i){if(dc(this),Object.hasOwn(e,b_))return e[b_](this);let r=Ds(i),s,o=zi(this),a=Dn(void 0);try{if(!(r&4)){let l=this.records.get(e);if(l===void 0){let u=UC(e)&&mc(e);u&&this.injectableDefInScope(u)?l=To(Kp(e),Iu):l=null,this.records.set(e,l)}if(l!=null)return this.hydrate(e,l,r)}let c=r&2?vc():this.parent;return t=r&8&&t===Cs?null:t,c.get(e,t)}catch(c){let l=bC(c);throw l===-200||l===-201?new Ce(l,null):c}finally{Dn(a),zi(o)}}resolveInjectorInitializers(){let e=Le(null),t=zi(this),i=Dn(void 0),r;try{let s=this.get(Ao,dr,{self:!0});for(let o of s)o()}finally{zi(t),Dn(i),Le(e)}}toString(){return"R3Injector[...]"}processProvider(e){e=Zn(e);let t=Nu(e)?e:Zn(e&&e.provide),i=LC(e);if(!Nu(e)&&e.multi===!0){let r=this.records.get(t);r||(r=To(void 0,Iu,!0),r.factory=()=>Zp(r.multi),this.records.set(t,r)),t=e,r.multi.push(e)}this.records.set(t,i)}hydrate(e,t,i){let r=Le(null);try{if(t.value===w_)throw fm("");return t.value===Iu&&(t.value=w_,t.value=t.factory(void 0,i)),typeof t.value=="object"&&t.value&&kC(t.value)&&this._ngOnDestroyHooks.add(t.value),t.value}finally{Le(r)}}injectableDefInScope(e){if(!e.providedIn)return!1;let t=Zn(e.providedIn);return typeof t=="string"?t==="any"||this.scopes.has(t):this.injectorDefTypes.has(t)}removeOnDestroy(e){let t=this._onDestroyHooks.indexOf(e);t!==-1&&this._onDestroyHooks.splice(t,1)}};function Kp(n){let e=mc(n),t=e!==null?e.factory:Is(n);if(t!==null)return t;if(n instanceof Fe)throw new Ce(-204,!1);if(n instanceof Function)return OC(n);throw new Ce(-204,!1)}function OC(n){if(n.length>0)throw new Ce(-204,!1);let t=xC(n);return t!==null?()=>t.factory(n):()=>new n}function LC(n){if(z_(n))return To(void 0,n.useValue);{let e=G_(n);return To(e,Iu)}}function G_(n,e,t){let i;if(Nu(n)){let r=Zn(n);return Is(r)||Kp(r)}else if(z_(n))i=()=>Zn(n.useValue);else if(PC(n))i=()=>n.useFactory(...Zp(n.deps||[]));else if(NC(n))i=(r,s)=>Ze(Zn(n.useExisting),s!==void 0&&s&8?8:void 0);else{let r=Zn(n&&(n.useClass||n.provide));if(FC(n))i=()=>new r(...Zp(n.deps));else return Is(r)||Kp(r)}return i}function dc(n){if(n.destroyed)throw new Ce(-205,!1)}function To(n,e,t=!1){return{factory:n,value:e,multi:t?[]:void 0}}function FC(n){return!!n.deps}function kC(n){return n!==null&&typeof n=="object"&&typeof n.ngOnDestroy=="function"}function UC(n){return typeof n=="function"||typeof n=="object"&&n.ngMetadataName==="InjectionToken"}function Jp(n,e){for(let t of n)Array.isArray(t)?Jp(t,e):t&&am(t)?Jp(t.\u0275providers,e):e(t)}function hn(n,e){let t;n instanceof As?(dc(n),t=n):t=new Yp(n);let i,r=zi(t),s=Dn(void 0);try{return e()}finally{zi(r),Dn(s)}}function j_(){return O_()!==void 0||ou()!=null}var bi=0,Be=1,je=2,Bt=3,ui=4,An=5,Ro=6,No=7,tn=8,Gi=9,ji=10,qt=11,Po=12,_m=13,kr=14,zn=15,mr=16,Fs=17,Wi=18,_c=19,Em=20,ur=21,Gu=22,fr=23,Jn=24,ju=25,W_=26,Ec=27,nn=28,$_=1;var Ur=7,xc=8,ks=9,En=10;function Br(n){return Array.isArray(n)&&typeof n[$_]=="object"}function di(n){return Array.isArray(n)&&n[$_]===!0}function xm(n){return(n.flags&4)!==0}function Hr(n){return n.componentOffset>-1}function Wu(n){return(n.flags&1)===1}function Us(n){return!!n.template}function Oo(n){return(n[je]&512)!==0}function Bs(n){return(n[je]&256)===256}var $u="svg",Sm="math";function pn(n){for(;Array.isArray(n);)n=n[bi];return n}function Mm(n,e){return pn(e[n])}function wi(n,e){return pn(e[n.index])}function qu(n,e){return n.data[e]}function q_(n,e){return n[e]}function bm(n,e,t,i){t>=n.data.length&&(n.data[t]=null,n.blueprint[t]=null),e[t]=i}function $i(n,e){let t=e[n];return Br(t)?t:t[bi]}function Xu(n){return(n[je]&128)===128}function X_(n){return di(n[Bt])}function Vr(n,e){return e==null?null:n[e]}function wm(n){n[Fs]=0}function Tm(n){n[je]&1024||(n[je]|=1024,Xu(n)&&Lo(n))}function Y_(n,e){for(;n>0;)e=e[kr],n--;return e}function Sc(n){return!!(n[je]&5120||n[Jn]?.dirty)}function Yu(n){n[ji].changeDetectionScheduler?.notify(8),n[je]&64&&(n[je]|=1024),Sc(n)&&Lo(n)}function Lo(n){n[ji].changeDetectionScheduler?.notify(0);let e=hr(n);for(;e!==null&&!(e[je]&4096||(e[je]|=4096,!Xu(e)));)e=hr(e)}function Zu(n,e){if(Bs(n))throw new Ce(911,!1);n[ur]===null&&(n[ur]=[]),n[ur].push(e)}function Z_(n,e){if(n[ur]===null)return;let t=n[ur].indexOf(e);t!==-1&&n[ur].splice(t,1)}function hr(n){let e=n[Bt];return di(e)?e[Bt]:e}function Cm(n){return n[No]??=[]}function Dm(n){return n.cleanup??=[]}function K_(n,e,t,i){let r=Cm(e);r.push(t),n.firstCreatePass&&Dm(n).push(i,r.length-1)}var et={lFrame:hE(null),bindingsEnabled:!0,skipHydrationRootTNode:null};var Qp=!1;function J_(){return et.lFrame.elementDepthCount}function Q_(){et.lFrame.elementDepthCount++}function Im(){et.lFrame.elementDepthCount--}function eE(){return et.bindingsEnabled}function tE(){return et.skipHydrationRootTNode!==null}function Am(n){return et.skipHydrationRootTNode===n}function Rm(){et.skipHydrationRootTNode=null}function Mt(){return et.lFrame.lView}function Ti(){return et.lFrame.tView}function Ku(n){return et.lFrame.contextLView=n,n[tn]}function Ju(n){return et.lFrame.contextLView=null,n}function fi(){let n=Nm();for(;n!==null&&n.type===64;)n=n.parent;return n}function Nm(){return et.lFrame.currentTNode}function nE(){let n=et.lFrame,e=n.currentTNode;return n.isParent?e:e.parent}function Fo(n,e){let t=et.lFrame;t.currentTNode=n,t.isParent=e}function Pm(){return et.lFrame.isParent}function iE(){et.lFrame.isParent=!1}function Om(){return Qp}function fc(n){let e=Qp;return Qp=n,e}function rE(){let n=et.lFrame,e=n.bindingRootIndex;return e===-1&&(e=n.bindingRootIndex=n.tView.bindingStartIndex),e}function sE(n){return et.lFrame.bindingIndex=n}function Qu(){return et.lFrame.bindingIndex++}function oE(n){let e=et.lFrame,t=e.bindingIndex;return e.bindingIndex=e.bindingIndex+n,t}function aE(){return et.lFrame.inI18n}function cE(n,e){let t=et.lFrame;t.bindingIndex=t.bindingRootIndex=n,ed(e)}function lE(){return et.lFrame.currentDirectiveIndex}function ed(n){et.lFrame.currentDirectiveIndex=n}function uE(n){let e=et.lFrame.currentDirectiveIndex;return e===-1?null:n[e]}function dE(){return et.lFrame.currentQueryIndex}function td(n){et.lFrame.currentQueryIndex=n}function BC(n){let e=n[Be];return e.type===2?e.declTNode:e.type===1?n[An]:null}function Lm(n,e,t){if(t&4){let r=e,s=n;for(;r=r.parent,r===null&&!(t&1);)if(r=BC(s),r===null||(s=s[kr],r.type&10))break;if(r===null)return!1;e=r,n=s}let i=et.lFrame=fE();return i.currentTNode=e,i.lView=n,!0}function nd(n){let e=fE(),t=n[Be];et.lFrame=e,e.currentTNode=t.firstChild,e.lView=n,e.tView=t,e.contextLView=n,e.bindingIndex=t.bindingStartIndex,e.inI18n=!1}function fE(){let n=et.lFrame,e=n===null?null:n.child;return e===null?hE(n):e}function hE(n){let e={currentTNode:null,isParent:!0,lView:null,tView:null,selectedIndex:-1,contextLView:null,elementDepthCount:0,currentNamespace:null,currentDirectiveIndex:-1,bindingRootIndex:-1,bindingIndex:-1,currentQueryIndex:0,parent:n,child:null,inI18n:!1};return n!==null&&(n.child=e),e}function pE(){let n=et.lFrame;return et.lFrame=n.parent,n.currentTNode=null,n.lView=null,n}var Fm=pE;function id(){let n=pE();n.isParent=!0,n.tView=null,n.selectedIndex=-1,n.contextLView=null,n.elementDepthCount=0,n.currentDirectiveIndex=-1,n.currentNamespace=null,n.bindingRootIndex=-1,n.bindingIndex=-1,n.currentQueryIndex=0}function mE(n){return(et.lFrame.contextLView=Y_(n,et.lFrame.contextLView))[tn]}function Hs(){return et.lFrame.selectedIndex}function zr(n){et.lFrame.selectedIndex=n}function gE(){let n=et.lFrame;return qu(n.tView,n.selectedIndex)}function km(){return et.lFrame.currentNamespace}var yE=!0;function rd(){return yE}function sd(n){yE=n}function em(n,e=null,t=null,i){let r=Um(n,e,t,i);return r.resolveInjectorInitializers(),r}function Um(n,e=null,t=null,i,r=new Set){let s=[t||dr,H_(n)],o;return new As(s,e||vc(),o||null,r)}var Kn=class n{static THROW_IF_NOT_FOUND=Cs;static NULL=new Co;static create(e,t){if(Array.isArray(e))return em({name:""},t,e,"");{let i=e.name??"";return em({name:i},e.parent,e.providers,i)}}static \u0275prov=ct({token:n,providedIn:"any",factory:()=>Ze(mm)});static __NG_ELEMENT_ID__=-1},Wt=new Fe(""),li=class{static __NG_ELEMENT_ID__=HC;static __NG_ENV_ID__=e=>e},Pu=class extends li{_lView;constructor(e){super(),this._lView=e}get destroyed(){return Bs(this._lView)}onDestroy(e){let t=this._lView;return Zu(t,e),()=>Z_(t,e)}};function HC(){return new Pu(Mt())}var vE=!1,_E=new Fe(""),Gr=(()=>{class n{taskId=0;pendingTasks=new Set;destroyed=!1;pendingTask=new un(!1);debugTaskTracker=ae(_E,{optional:!0});get hasPendingTasks(){return this.destroyed?!1:this.pendingTask.value}get hasPendingTasksObservable(){return this.destroyed?new rt(t=>{t.next(!1),t.complete()}):this.pendingTask}add(){!this.hasPendingTasks&&!this.destroyed&&this.pendingTask.next(!0);let t=this.taskId++;return this.pendingTasks.add(t),this.debugTaskTracker?.add(t),t}has(t){return this.pendingTasks.has(t)}remove(t){this.pendingTasks.delete(t),this.debugTaskTracker?.remove(t),this.pendingTasks.size===0&&this.hasPendingTasks&&this.pendingTask.next(!1)}ngOnDestroy(){this.pendingTasks.clear(),this.hasPendingTasks&&this.pendingTask.next(!1),this.destroyed=!0,this.pendingTask.unsubscribe()}static \u0275prov=ct({token:n,providedIn:"root",factory:()=>new n})}return n})(),tm=class extends zt{__isAsync;destroyRef=void 0;pendingTasks=void 0;constructor(e=!1){super(),this.__isAsync=e,j_()&&(this.destroyRef=ae(li,{optional:!0})??void 0,this.pendingTasks=ae(Gr,{optional:!0})??void 0)}emit(e){let t=Le(null);try{super.next(e)}finally{Le(t)}}subscribe(e,t,i){let r=e,s=t||(()=>null),o=i;if(e&&typeof e=="object"){let c=e;r=c.next?.bind(c),s=c.error?.bind(c),o=c.complete?.bind(c)}this.__isAsync&&(s=this.wrapInTimeout(s),r&&(r=this.wrapInTimeout(r)),o&&(o=this.wrapInTimeout(o)));let a=super.subscribe({next:r,error:s,complete:o});return e instanceof ln&&e.add(a),a}wrapInTimeout(e){return t=>{let i=this.pendingTasks?.add();setTimeout(()=>{try{e(t)}finally{i!==void 0&&this.pendingTasks?.remove(i)}})}}},In=tm;function Ou(...n){}function Bm(n){let e,t;function i(){n=Ou;try{t!==void 0&&typeof cancelAnimationFrame=="function"&&cancelAnimationFrame(t),e!==void 0&&clearTimeout(e)}catch{}}return e=setTimeout(()=>{n(),i()}),typeof requestAnimationFrame=="function"&&(t=requestAnimationFrame(()=>{n(),i()})),()=>i()}function EE(n){return queueMicrotask(()=>n()),()=>{n=Ou}}var xE="isAngularZone",jt=class n{hasPendingMacrotasks=!1;hasPendingMicrotasks=!1;isStable=!0;onUnstable=new In(!1);onMicrotaskEmpty=new In(!1);onStable=new In(!1);onError=new In(!1);constructor(e){let{enableLongStackTrace:t=!1,shouldCoalesceEventChangeDetection:i=!1,shouldCoalesceRunChangeDetection:r=!1,scheduleInRootZone:s=vE}=e;if(typeof Zone>"u")throw new Ce(908,!1);Zone.assertZonePatched();let o=this;o._nesting=0,o._outer=o._inner=Zone.current,Zone.TaskTrackingZoneSpec&&(o._inner=o._inner.fork(new Zone.TaskTrackingZoneSpec)),t&&Zone.longStackTraceZoneSpec&&(o._inner=o._inner.fork(Zone.longStackTraceZoneSpec)),o.shouldCoalesceEventChangeDetection=!r&&i,o.shouldCoalesceRunChangeDetection=r,o.callbackScheduled=!1,o.scheduleInRootZone=s,GC(o)}static isInAngularZone(){return typeof Zone<"u"&&Zone.current.get(xE)===!0}static assertInAngularZone(){if(!n.isInAngularZone())throw new Ce(909,!1)}static assertNotInAngularZone(){if(n.isInAngularZone())throw new Ce(909,!1)}run(e,t,i){return this._inner.run(e,t,i)}runTask(e,t,i,r){let s=this._inner,o=s.scheduleEventTask("NgZoneEvent: "+r,e,VC,Ou,Ou);try{return s.runTask(o,t,i)}finally{s.cancelTask(o)}}runGuarded(e,t,i){return this._inner.runGuarded(e,t,i)}runOutsideAngular(e){return this._outer.run(e)}},VC={};function Hm(n){if(n._nesting==0&&!n.hasPendingMicrotasks&&!n.isStable)try{n._nesting++,n.onMicrotaskEmpty.emit(null)}finally{if(n._nesting--,!n.hasPendingMicrotasks)try{n.runOutsideAngular(()=>n.onStable.emit(null))}finally{n.isStable=!0}}}function zC(n){if(n.isCheckStableRunning||n.callbackScheduled)return;n.callbackScheduled=!0;function e(){Bm(()=>{n.callbackScheduled=!1,nm(n),n.isCheckStableRunning=!0,Hm(n),n.isCheckStableRunning=!1})}n.scheduleInRootZone?Zone.root.run(()=>{e()}):n._outer.run(()=>{e()}),nm(n)}function GC(n){let e=()=>{zC(n)};n._inner=n._inner.fork({name:"angular",properties:{[xE]:!0},onInvokeTask:(t,i,r,s,o,a)=>{if(jC(a))return t.invokeTask(r,s,o,a);try{return T_(n),t.invokeTask(r,s,o,a)}finally{(n.shouldCoalesceEventChangeDetection&&s.type==="eventTask"||n.shouldCoalesceRunChangeDetection)&&e(),C_(n)}},onInvoke:(t,i,r,s,o,a,c)=>{try{return T_(n),t.invoke(r,s,o,a,c)}finally{n.shouldCoalesceRunChangeDetection&&!n.callbackScheduled&&!WC(a)&&e(),C_(n)}},onHasTask:(t,i,r,s)=>{t.hasTask(r,s),i===r&&(s.change=="microTask"?(n._hasPendingMicrotasks=s.microTask,nm(n),Hm(n)):s.change=="macroTask"&&(n.hasPendingMacrotasks=s.macroTask))},onHandleError:(t,i,r,s)=>(t.handleError(r,s),n.runOutsideAngular(()=>n.onError.emit(s)),!1)})}function nm(n){n._hasPendingMicrotasks||(n.shouldCoalesceEventChangeDetection||n.shouldCoalesceRunChangeDetection)&&n.callbackScheduled===!0?n.hasPendingMicrotasks=!0:n.hasPendingMicrotasks=!1}function T_(n){n._nesting++,n.isStable&&(n.isStable=!1,n.onUnstable.emit(null))}function C_(n){n._nesting--,Hm(n)}var hc=class{hasPendingMicrotasks=!1;hasPendingMacrotasks=!1;isStable=!0;onUnstable=new In;onMicrotaskEmpty=new In;onStable=new In;onError=new In;run(e,t,i){return e.apply(t,i)}runGuarded(e,t,i){return e.apply(t,i)}runOutsideAngular(e){return e()}runTask(e,t,i,r){return e.apply(t,i)}};function jC(n){return SE(n,"__ignore_ng_zone__")}function WC(n){return SE(n,"__scheduler_tick__")}function SE(n,e){return!Array.isArray(n)||n.length!==1?!1:n[0]?.data?.[e]===!0}var pr=class{_console=console;handleError(e){this._console.error("ERROR",e)}};function ME(n){return $C(n)?n:new im(n)}function $C(n){return n instanceof Error||typeof n=="object"&&n!==null&&typeof n.name=="string"&&typeof n.message=="string"}var im=class extends Error{constructor(e){super(String(e),{cause:e}),this.name="ErrorBoundaryWrappedError"}},Ci=new Fe("",{factory:()=>{let n=ae(jt),e=ae(fn),t=!1,i;return r=>{n.runOutsideAngular(()=>{e.destroyed&&!i?t?console.error("ERROR",r):setTimeout(()=>{throw r}):(i??=e.get(pr),i.handleError(r))})}}}),bE={provide:Ao,useValue:()=>{let n=ae(pr,{optional:!0})},multi:!0},qC=new Fe("",{factory:()=>{let n=ae(Wt).defaultView;if(!n)return;let e=ae(Ci),t=s=>{e(s.reason),s.preventDefault()},i=s=>{s.error?e(s.error):e(new Error(s.message,{cause:s})),s.preventDefault()},r=()=>{n.addEventListener("unhandledrejection",t),n.addEventListener("error",i)};typeof Zone<"u"?Zone.root.run(r):r(),ae(li).onDestroy(()=>{n.removeEventListener("error",i),n.removeEventListener("unhandledrejection",t)})}});function Vm(){return Fr([B_(()=>{ae(qC)})])}function Rn(n,e){let[t,i,r]=Ap(n,e?.equal),s=t,o=s[_n];return s.set=i,s.update=r,s.asReadonly=wE.bind(s),s}function wE(){let n=this[_n];if(n.readonlyFn===void 0){let e=()=>this();e[_n]=n,n.readonlyFn=e}return n.readonlyFn}var Mc=new Fe("",{factory:()=>XC}),XC="ng";var od=new Fe(""),bc=new Fe("",{providedIn:"platform",factory:()=>"unknown"});var ad=new Fe("",{factory:()=>ae(Wt).body?.querySelector("[ngCspNonce]")?.getAttribute("ngCspNonce")||null});var cd=(()=>{class n{view;node;constructor(t,i){this.view=t,this.node=i}static __NG_ELEMENT_ID__=YC}return n})();function YC(){return new cd(Mt(),fi())}var Rs=class{},wc=new Fe("",{factory:()=>!0});var zm=new Fe(""),ld=(()=>{class n{static \u0275prov=ct({token:n,providedIn:"root",factory:()=>new rm})}return n})(),rm=class{dirtyEffectCount=0;queues=new Map;add(e){this.enqueue(e),this.schedule(e)}schedule(e){e.dirty&&this.dirtyEffectCount++}remove(e){let t=e.zone,i=this.queues.get(t);i.has(e)&&(i.delete(e),e.dirty&&this.dirtyEffectCount--)}enqueue(e){let t=e.zone;this.queues.has(t)||this.queues.set(t,new Set);let i=this.queues.get(t);i.has(e)||i.add(e)}flush(){for(;this.dirtyEffectCount>0;){let e=!1;for(let[t,i]of this.queues)t===null?e||=this.flushQueue(i):e||=t.run(()=>this.flushQueue(i));e||(this.dirtyEffectCount=0)}}flushQueue(e){let t=!1;for(let i of e)i.dirty&&(this.dirtyEffectCount--,t=!0,i.run());return t}},Lu=class{constructor(e){this[_n]=e}destroy(){this[_n].destroy()}};function ud(n,e){let t=e?.injector??ae(Kn),i=e?.manualCleanup!==!0?t.get(li):null,r,s=t.get(cd,null,{optional:!0}),o=t.get(Rs);return s!==null?(r=CE(s.view,o,n),i instanceof Pu&&i._lView===s.view&&(i=null)):r=JC(n,t.get(ld),o),r.injector=t,i!==null&&(r.onDestroyFns=[i.onDestroy(()=>r.destroy())]),new Lu(r)}var TE=at(he({},Np),{cleanupFns:void 0,zone:null,onDestroyFns:null,run(){let n=fc(!1);try{Pp(this)}finally{fc(n)}},cleanup(){if(!this.cleanupFns?.length)return;let n=Le(null);try{for(;this.cleanupFns.length;)this.cleanupFns.pop()()}finally{this.cleanupFns=[],Le(n)}}}),ZC=at(he({},TE),{consumerMarkedDirty(){this.scheduler.schedule(this),this.notifier.notify(12)},destroy(){if(xs(this),this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();this.cleanup(),this.scheduler.remove(this)}}),KC=at(he({},TE),{consumerMarkedDirty(){this.view[je]|=4096,Lo(this.view),this.notifier.notify(13)},destroy(){if(xs(this),this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();this.cleanup(),this.view[fr]?.delete(this)}});function CE(n,e,t){let i=Object.create(KC);return i.view=n,i.zone=typeof Zone<"u"?Zone.current:null,i.notifier=e,i.userFn=t,i.fn=DE(i,t),n[fr]??=new Set,n[fr].add(i),i.consumerMarkedDirty(i),i}function JC(n,e,t){let i=Object.create(ZC);return i.userFn=n,i.fn=DE(i,n),i.scheduler=e,i.notifier=t,i.zone=typeof Zone<"u"?Zone.current:null,i.scheduler.add(i),i.notifier.notify(12),i}function DE(n,e){return()=>{e(t=>(n.cleanupFns??=[]).push(t))}}var _g=Symbol("InputSignalNode#UNSET"),ox=at(he({},oc),{transformFn:void 0,applyValueToInputSignal(n,e){Ss(n,e)}});function Eg(n){return{toString:n}.toString()}var mt=(function(n){return n[n.TemplateCreateStart=0]="TemplateCreateStart",n[n.TemplateCreateEnd=1]="TemplateCreateEnd",n[n.TemplateUpdateStart=2]="TemplateUpdateStart",n[n.TemplateUpdateEnd=3]="TemplateUpdateEnd",n[n.LifecycleHookStart=4]="LifecycleHookStart",n[n.LifecycleHookEnd=5]="LifecycleHookEnd",n[n.OutputStart=6]="OutputStart",n[n.OutputEnd=7]="OutputEnd",n[n.BootstrapApplicationStart=8]="BootstrapApplicationStart",n[n.BootstrapApplicationEnd=9]="BootstrapApplicationEnd",n[n.BootstrapComponentStart=10]="BootstrapComponentStart",n[n.BootstrapComponentEnd=11]="BootstrapComponentEnd",n[n.ChangeDetectionStart=12]="ChangeDetectionStart",n[n.ChangeDetectionEnd=13]="ChangeDetectionEnd",n[n.ChangeDetectionSyncStart=14]="ChangeDetectionSyncStart",n[n.ChangeDetectionSyncEnd=15]="ChangeDetectionSyncEnd",n[n.AfterRenderHooksStart=16]="AfterRenderHooksStart",n[n.AfterRenderHooksEnd=17]="AfterRenderHooksEnd",n[n.ComponentStart=18]="ComponentStart",n[n.ComponentEnd=19]="ComponentEnd",n[n.DeferBlockStateStart=20]="DeferBlockStateStart",n[n.DeferBlockStateEnd=21]="DeferBlockStateEnd",n[n.DynamicComponentStart=22]="DynamicComponentStart",n[n.DynamicComponentEnd=23]="DynamicComponentEnd",n[n.HostBindingsUpdateStart=24]="HostBindingsUpdateStart",n[n.HostBindingsUpdateEnd=25]="HostBindingsUpdateEnd",n})(mt||{}),gd=class{previousValue;currentValue;firstChange;constructor(e,t,i){this.previousValue=e,this.currentValue=t,this.firstChange=i}isFirstChange(){return this.firstChange}};function ax(n,e,t,i){e!==null?e.applyValueToInputSignal(e,i):n[t]=i}var cx=null,Nd=(()=>{cx=IE;let n=()=>IE;return n.ngInherit=!0,n})();function pD(){return cx}function IE(n){return n.type.prototype.ngOnChanges&&(n.setInput=gD),mD}function mD(){let n=lx(this),e=n?.current;if(e){let t=n.previous;if(t===Ls)n.previous=e;else for(let i in e)t[i]=e[i];n.current=null,this.ngOnChanges(e)}}function gD(n,e,t,i,r){let s=this.declaredInputs[i],o=lx(n)||yD(n,{previous:Ls,current:null}),a=o.current||(o.current={}),c=o.previous,l=c[s];a[s]=new gd(l&&l.currentValue,t,c===Ls),ax(n,e,r,t)}var Zm="__ngSimpleChanges__";function lx(n){return Object.hasOwn(n,Zm)&&n[Zm]||null}function yD(n,e){return n[Zm]=e}var AE=[];var bt=function(n,e=null,t){for(let i=0;i<AE.length;i++){let r=AE[i];r(n,e,t)}};function vD(n,e,t){let{ngOnChanges:i,ngOnInit:r,ngDoCheck:s}=e.type.prototype;if(i){let o=pD()(e);(t.preOrderHooks??=[]).push(n,o),(t.preOrderCheckHooks??=[]).push(n,o)}r&&(t.preOrderHooks??=[]).push(0-n,r),s&&((t.preOrderHooks??=[]).push(n,s),(t.preOrderCheckHooks??=[]).push(n,s))}function _D(n,e){for(let t=e.directiveStart,i=e.directiveEnd;t<i;t++){let s=n.data[t].type.prototype,{ngAfterContentInit:o,ngAfterContentChecked:a,ngAfterViewInit:c,ngAfterViewChecked:l,ngOnDestroy:u}=s;o&&(n.contentHooks??=[]).push(-t,o),a&&((n.contentHooks??=[]).push(t,a),(n.contentCheckHooks??=[]).push(t,a)),c&&(n.viewHooks??=[]).push(-t,c),l&&((n.viewHooks??=[]).push(t,l),(n.viewCheckHooks??=[]).push(t,l)),u!=null&&(n.destroyHooks??=[]).push(t,u)}}function fd(n,e,t){ux(n,e,3,t)}function hd(n,e,t,i){(n[je]&3)===t&&ux(n,e,t,i)}function Gm(n,e){let t=n[je];(t&3)===e&&(t&=8191,t+=1,n[je]=t)}function ux(n,e,t,i){let r=i!==void 0?n[Fs]&65535:0,s=i??-1,o=e.length-1,a=0;for(let c=r;c<o;c++)if(typeof e[c+1]=="number"){if(a=e[c],i!=null&&a>=i)break}else e[c]<0&&(n[Fs]+=65536),(a<s||s==-1)&&(ED(n,t,e,c),n[Fs]=(n[Fs]&4294901760)+c+2),c++}function RE(n,e){bt(mt.LifecycleHookStart,n,e);let t=Le(null);try{e.call(n)}finally{Le(t),bt(mt.LifecycleHookEnd,n,e)}}function ED(n,e,t,i){let r=t[i]<0,s=t[i+1],o=r?-t[i]:t[i],a=n[o];r?n[je]>>13<n[Fs]>>16&&(n[je]&3)===e&&(n[je]+=8192,RE(a,s)):RE(a,s)}var Bo=-1,Ic=class{factory;name;injectImpl;resolving=!1;canSeeViewProviders;multi;componentProviders;index;providerFactory;constructor(e,t,i,r){this.factory=e,this.name=r,this.canSeeViewProviders=t,this.injectImpl=i}};function xD(n){return(n.flags&8)!==0}function SD(n){return(n.flags&16)!==0}function MD(n,e,t){let i=0;for(;i<t.length;){let r=t[i];if(typeof r=="number"){if(r!==0)break;i++;let s=t[i++],o=t[i++],a=t[i++];n.setAttribute(e,o,a,s)}else{let s=r,o=t[++i];wD(s)?n.setProperty(e,s,o):n.setAttribute(e,s,o),i++}}return i}function bD(n){return n===3||n===4||n===6}function wD(n){return n.charCodeAt(0)===64}function Pd(n,e){if(!(e===null||e.length===0))if(n===null||n.length===0)n=e.slice();else{let t=-1;for(let i=0;i<e.length;i++){let r=e[i];typeof r=="number"?t=r:t===0||(t===-1||t===2?NE(n,t,r,null,e[++i]):NE(n,t,r,null,null))}}return n}function NE(n,e,t,i,r){let s=0,o=n.length;if(e===-1)o=-1;else for(;s<n.length;){let a=n[s++];if(typeof a=="number"){if(a===e){o=-1;break}else if(a>e){o=s-1;break}}}for(;s<n.length;){let a=n[s];if(typeof a=="number")break;if(a===t){r!==null&&(n[s+1]=r);return}s++,r!==null&&s++}o!==-1&&(n.splice(o,0,e),s=o+1),n.splice(s++,0,t),r!==null&&n.splice(s++,0,r)}function dx(n){return n!==Bo}function yd(n){return n&1048575}function TD(n){return n>>20}function vd(n,e){let t=TD(n),i=e;for(;t>0;)i=i[kr],t--;return i}var Km=!0;function _d(n){let e=Km;return Km=n,e}var CD=256,fx=CD-1,hx=5,DD=0,qi={};function ID(n,e,t){let i;typeof t=="string"?i=t.charCodeAt(0)||0:Object.hasOwn(t,Ns)&&(i=t[Ns]),i==null&&(i=t[Ns]=DD++);let r=i&fx,s=1<<r;e.data[n+(r>>hx)]|=s}function px(n,e){let t=mx(n,e);if(t!==-1)return t;let i=e[Be];i.firstCreatePass&&(n.injectorIndex=e.length,jm(i.data,n),jm(e,null),jm(i.blueprint,null));let r=xg(n,e),s=n.injectorIndex;if(dx(r)){let o=yd(r),a=vd(r,e),c=a[Be].data;for(let l=0;l<8;l++)e[s+l]=a[o+l]|c[o+l]}return e[s+8]=r,s}function jm(n,e){n.push(0,0,0,0,0,0,0,0,e)}function mx(n,e){return n.injectorIndex===-1||n.parent&&n.parent.injectorIndex===n.injectorIndex||e[n.injectorIndex+8]===null?-1:n.injectorIndex}function xg(n,e){if(n.parent&&n.parent.injectorIndex!==-1)return n.parent.injectorIndex;let t=0,i=null,r=e;for(;r!==null;){if(i=Ex(r),i===null)return Bo;if(t++,r=r[kr],i.injectorIndex!==-1)return i.injectorIndex|t<<20}return Bo}function AD(n,e,t){ID(n,e,t)}function gx(n,e,t){if(t&8||n!==void 0)return n;Hu(e,"NodeInjector")}function yx(n,e,t,i){if(t&8&&i===void 0&&(i=null),(t&3)===0){let r=n[Gi],s=Dn(void 0);try{return r?r.get(e,i,t&8):hm(e,i,t&8)}finally{Dn(s)}}return gx(i,e,t)}function vx(n,e,t,i=0,r){if(n!==null){if(e[je]&2048&&!(i&2)){let o=OD(n,e,t,i,qi);if(o!==qi)return o}let s=_x(n,e,t,i,qi);if(s!==qi)return s}return yx(e,t,i,r)}function _x(n,e,t,i,r){let s=ND(t);if(typeof s=="function"){if(!Lm(e,n,i))return i&1?gx(r,t,i):yx(e,t,i,r);try{let o;if(o=s(i),o==null&&!(i&8))Hu(t);else return o}finally{Fm()}}else if(typeof s=="number"){let o=null,a=mx(n,e),c=Bo,l=i&1?e[zn][An]:null;for((a===-1||i&4)&&(c=a===-1?xg(n,e):e[a+8],c===Bo||!OE(i,!1)?a=-1:(o=e[Be],a=yd(c),e=vd(c,e)));a!==-1;){let u=e[Be];if(PE(s,a,u.data)){let d=RD(a,e,t,o,i,l);if(d!==qi)return d}c=e[a+8],c!==Bo&&OE(i,e[Be].data[a+8]===l)&&PE(s,a,e)?(o=u,a=yd(c),e=vd(c,e)):a=-1}}return r}function RD(n,e,t,i,r,s){let o=e[Be],a=o.data[n+8],c=i==null?Hr(a)&&Km:i!=o&&(a.type&3)!==0,l=r&1&&s===a,u=pd(a,o,t,c,l);return u!==null?Ed(e,o,u,a,r):qi}function pd(n,e,t,i,r){let s=n.providerIndexes,o=e.data,a=s&1048575,c=n.directiveStart,l=n.directiveEnd,u=s>>20,d=i?a:a+u,f=r?a+u:l;for(let h=d;h<f;h++){let g=o[h];if(h<c&&t===g||h>=c&&g.type===t)return h}if(r){let h=o[c];if(h&&Us(h)&&h.type===t)return c}return null}function Ed(n,e,t,i,r){let s=n[t],o=e.data;if(s instanceof Ic){let a=s;if(a.resolving)throw fm("");let c=_d(a.canSeeViewProviders);a.resolving=!0;let l=o[t].type||o[t],u,d=a.injectImpl?Dn(a.injectImpl):null,f=Lm(n,i,0),h=Le(null);try{s=n[t]=a.factory(void 0,r,o,n,i),e.firstCreatePass&&t>=i.directiveStart&&vD(t,o[t],e)}finally{Le(h),d!==null&&Dn(d),_d(c),a.resolving=!1,Fm()}}return s}function ND(n){if(typeof n=="string")return n.charCodeAt(0)||0;let e=Object.hasOwn(n,Ns)?n[Ns]:void 0;return typeof e=="number"?e>=0?e&fx:PD:e}function PE(n,e,t){let i=1<<n;return!!(t[e+(n>>hx)]&i)}function OE(n,e){return!(n&2)&&!(n&1&&e)}var gr=class{_tNode;_lView;constructor(e,t){this._tNode=e,this._lView=t}get(e,t,i){return vx(this._tNode,this._lView,e,Ds(i),t)}};function PD(){return new gr(fi(),Mt())}function OD(n,e,t,i,r){let s=n,o=e,a=i&1?e[zn][An]:null;for(;s!==null&&o!==null&&o[je]&2048&&!Oo(o);){let c=_x(s,o,t,i|2,qi);if(c!==qi)return c;if(i&=-5,i&1&&s===a)return r;let l=s.parent;if(!l){let u=o[Em];if(u){let d=u.get(t,qi,i);if(d!==qi)return d}l=Ex(o),o=o[kr]}s=l}return r}function Ex(n){let e=n[Be],t=e.type;return t===2?e.declTNode:t===1?n[An]:null}function Xt(n){return{token:n.token,providedIn:n.autoProvided===!1?null:"root",factory:n.factory,value:void 0}}function LD(){return Go(fi(),Mt())}function Go(n,e){return new Ws(wi(n,e))}var Ws=(()=>{class n{nativeElement;constructor(t){this.nativeElement=t}static __NG_ELEMENT_ID__=LD}return n})();function FD(n){return n instanceof Ws?n.nativeElement:n}function kD(){return this._results[Symbol.iterator]()}var xd=class{_emitDistinctChangesOnly;dirty=!0;_onDirty=void 0;_results=[];_changesDetected=!1;_changes=void 0;length=0;first=void 0;last=void 0;get changes(){return this._changes??=new zt}constructor(e=!1){this._emitDistinctChangesOnly=e}get(e){return this._results[e]}map(e){return this._results.map(e)}filter(e){return this._results.filter(e)}find(e){return this._results.find(e)}reduce(e,t){return this._results.reduce(e,t)}forEach(e){this._results.forEach(e)}some(e){return this._results.some(e)}toArray(){return this._results.slice()}toString(){return this._results.toString()}reset(e,t){this.dirty=!1;let i=F_(e);(this._changesDetected=!L_(this._results,i,t))&&(this._results=i,this.length=i.length,this.last=i[this.length-1],this.first=i[0])}notifyOnChanges(){this._changes!==void 0&&(this._changesDetected||!this._emitDistinctChangesOnly)&&this._changes.next(this)}onDirty(e){this._onDirty=e}setDirty(){this.dirty=!0,this._onDirty?.()}destroy(){this._changes!==void 0&&(this._changes.complete(),this._changes.unsubscribe())}[Symbol.iterator]=kD};function xx(n){return(n.flags&128)===128}var Sg=(function(n){return n[n.OnPush=0]="OnPush",n[n.Eager=1]="Eager",n[n.Default=1]="Default",n})(Sg||{}),Sx=new Map,UD=0;function BD(){return UD++}function HD(n){Sx.set(n[_c],n)}function Jm(n){Sx.delete(n[_c])}var LE="__ngContext__";function Ho(n,e){Br(e)?(n[LE]=e[_c],HD(e)):n[LE]=e}function Mx(n){return wx(n[Po])}function bx(n){return wx(n[ui])}function wx(n){for(;n!==null&&!di(n);)n=n[ui];return n}var Qm;function Mg(n){Qm=n}function Tx(){if(Qm!==void 0)return Qm;if(typeof document<"u")return document;throw new Ce(210,!1)}var Cx=!1,Dx=new Fe("",{factory:()=>Cx});var FE=new WeakMap;function VD(n,e){if(n==null||typeof n!="object")return;let t=FE.get(n);t||(t=new WeakSet,FE.set(n,t)),t.add(e)}var zD=(n,e,t,i)=>{};function GD(n,e,t,i){zD(n,e,t,i)}function bg(n){return(n.flags&32)===32}var jD=()=>null;function eg(n,e,t=!1){return jD(n,e,t)}function Ix(n,e){let t=n.contentQueries;if(t!==null){let i=Le(null);try{for(let r=0;r<t.length;r+=2){let s=t[r],o=t[r+1];if(o!==-1){let a=n.data[o];td(s),a.contentQueries(2,e[o],o)}}}finally{Le(i)}}}function tg(n,e,t){td(0);let i=Le(null);try{e(n,t)}finally{Le(i)}}function Ax(n,e,t){if(xm(e)){let i=Le(null);try{let r=e.directiveStart,s=e.directiveEnd;for(let o=r;o<s;o++){let a=n.data[o];if(a.contentQueries){let c=t[o];a.contentQueries(1,c,o)}}}finally{Le(i)}}}var Ii=(function(n){return n[n.Emulated=0]="Emulated",n[n.None=2]="None",n[n.ShadowDom=3]="ShadowDom",n[n.ExperimentalIsolatedShadowDom=4]="ExperimentalIsolatedShadowDom",n})(Ii||{}),ng=class{changingThisBreaksApplicationSecurity;constructor(e){this.changingThisBreaksApplicationSecurity=e}toString(){return`SafeValue must use [property]=binding: ${this.changingThisBreaksApplicationSecurity}`}};function Sd(n){return n instanceof ng?n.changingThisBreaksApplicationSecurity:n}var WD={"http://www.w3.org/2000/svg":$u,"http://www.w3.org/1998/Math/MathML":Sm};function $D(n,e){return n.createText(e)}function qD(n,e,t){n.setValue(e,t)}function Rx(n,e,t){return n.createElement(e,t)}function Vs(n,e,t,i,r){n.insertBefore(e,t,i,r)}function Nx(n,e,t){n.appendChild(e,t)}function kE(n,e,t,i,r){i!==null?Vs(n,e,t,i,r):Nx(n,e,t)}function XD(n,e,t,i){n.removeChild(null,e,t,i)}function YD(n,e,t){n.setAttribute(e,"style",t)}function ZD(n,e,t){t===""?n.removeAttribute(e,"class"):n.setAttribute(e,"class",t)}function Px(n,e,t){let{mergedAttrs:i,classes:r,styles:s}=t;i!==null&&MD(n,e,i),r!==null&&ZD(n,e,r),s!==null&&YD(n,e,s)}function KD(n){return n instanceof Function?n():n}function JD(n,e,t){let i=n.length;for(;;){let r=n.indexOf(e,t);if(r===-1)return r;if(r===0||n.charCodeAt(r-1)<=32){let s=e.length;if(r+s===i||n.charCodeAt(r+s)<=32)return r}t=r+1}}var Ox="ng-template";function QD(n,e,t,i){let r=0;if(i){for(;r<e.length&&typeof e[r]=="string";r+=2)if(e[r]==="class"&&JD(e[r+1].toLowerCase(),t,0)!==-1)return!0}else if(wg(n))return!1;if(r=e.indexOf(1,r),r>-1){let s;for(;++r<e.length&&typeof(s=e[r])=="string";)if(s.toLowerCase()===t)return!0}return!1}function wg(n){return n.type===4&&n.value!==Ox}function eI(n,e,t){let i=n.type===4&&!t?Ox:n.value;return e===i}function tI(n,e,t){let i=4,r=n.attrs,s=r!==null?rI(r):0,o=!1;for(let a=0;a<e.length;a++){let c=e[a];if(typeof c=="number"){if(!o&&!Di(i)&&!Di(c))return!1;if(o&&Di(c))continue;o=!1,i=c|i&1;continue}if(!o)if(i&4){if(i=2|i&1,c!==""&&!eI(n,c,t)||c===""&&e.length===1){if(Di(i))return!1;o=!0}}else if(i&8){if(r===null||!QD(n,r,c,t)){if(Di(i))return!1;o=!0}}else{let l=e[++a],u=nI(c,r,wg(n),t);if(u===-1){if(Di(i))return!1;o=!0;continue}if(l!==""){let d;if(u>s?d="":d=r[u+1].toLowerCase(),i&2&&l!==d){if(Di(i))return!1;o=!0}}}}return Di(i)||o}function Di(n){return(n&1)===0}function nI(n,e,t,i){if(e===null)return-1;let r=0;if(i||!t){let s=!1;for(;r<e.length;){let o=e[r];if(o===n)return r;if(o===3||o===6)s=!0;else if(o===1||o===2){let a=e[++r];for(;typeof a=="string";)a=e[++r];continue}else{if(o===4)break;if(o===0){r+=4;continue}}r+=s?1:2}return-1}else return sI(e,n)}function iI(n,e,t=!1){for(let i=0;i<e.length;i++)if(tI(n,e[i],t))return!0;return!1}function rI(n){for(let e=0;e<n.length;e++){let t=n[e];if(bD(t))return e}return n.length}function sI(n,e){let t=n.indexOf(4);if(t>-1)for(t++;t<n.length;){let i=n[t];if(typeof i=="number")return-1;if(i===e)return t;t++}return-1}function UE(n,e){return n?":not("+e.trim()+")":e}function oI(n){let e=n[0],t=1,i=2,r="",s=!1;for(;t<n.length;){let o=n[t];if(typeof o=="string")if(i&2){let a=n[++t];r+="["+o+(a.length>0?'="'+a+'"':"")+"]"}else i&8?r+="."+o:i&4&&(r+=" "+o);else r!==""&&!Di(o)&&(e+=UE(s,r),r=""),i=o,s=s||!Di(i);t++}return r!==""&&(e+=UE(s,r)),e}function aI(n){return n.map(oI).join(",")}function cI(n){let e=[],t=[],i=1,r=2;for(;i<n.length;){let s=n[i];if(typeof s=="string")r===2?s!==""&&e.push(s,n[++i]):r===8&&t.push(s);else{if(!Di(r))break;r=s}i++}return t.length&&e.push(1,...t),e}var Yi={},Xi=(function(n){return n[n.Important=1]="Important",n[n.DashCase=2]="DashCase",n})(Xi||{}),lI;function Tg(n,e){return lI(n,e)}var Cg=new Set;var z5=typeof document<"u"&&typeof document?.documentElement?.getAnimations=="function";var Md=new WeakMap;function Lx(n){return n?n[kr]??n:null}var ko=new WeakSet;function uI(n,e,t){let i=Md.get(n);if(!i||i.length===0)return;let r=e.parentNode,s=e.previousSibling,o=Lx(t);for(let a=i.length-1;a>=0;a--){let{el:c,declarationView:l}=i[a],u=c.parentNode;c===e?(i.splice(a,1),ko.add(c),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}}))):s&&c===s?(i.splice(a,1),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),c.parentNode?.removeChild(c)):u&&r&&u!==r&&(o===null||l===null||o===l)&&(i.splice(a,1),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),c.parentNode?.removeChild(c))}i.length===0&&Md.delete(n)}function dI(n,e,t){let i=Lx(t),r=Md.get(n);r?r.some(s=>s.el===e)||r.push({el:e,declarationView:i}):Md.set(n,[{el:e,declarationView:i}])}var Dg=(function(n){return n[n.CHANGE_DETECTION=0]="CHANGE_DETECTION",n[n.AFTER_NEXT_RENDER=1]="AFTER_NEXT_RENDER",n})(Dg||{}),jo=new Fe(""),BE=new Set;function $s(n){BE.has(n)||(BE.add(n),performance?.mark?.("mark_feature_usage",{detail:{feature:n}}))}var Fx=(()=>{class n{impl=null;execute(){this.impl?.execute()}static \u0275prov=ct({token:n,providedIn:"root",factory:()=>new n})}return n})();var ig=null;function HE(n,e,t,i){ig?.maybeQueueEnterAnimation(n,e,t,i)}function VE(n,e,t,i){ig===null?i(!1):ig.runLeaveAnimationsWithCallback(n,e,t,i)}function Uo(n,e,t,i,r,s,o,a){if(r!=null){let c,l=!1;di(r)?c=r:Br(r)&&(l=!0,r=r[bi]);let u=pn(r);n===0&&i!==null?(HE(a,i,s,t),o==null?Nx(e,i,u):Vs(e,i,u,o||null,!0)):n===1&&i!==null?(Vs(e,i,u,o||null,!0),uI(s,u,a),ko.has(u)||HE(a,i,s,t)):n===2?(a?.[W_]?.leave?.has(s.index)&&dI(s,u,a),ko.delete(u),VE(a,s,t,d=>{if(ko.has(u)){ko.delete(u);return}XD(e,u,l,d)})):n===3&&(ko.delete(u),VE(a,s,t,()=>{e.destroyNode(u)})),c!=null&&bI(e,n,t,c,s,i,o)}}function fI(n,e){kx(n,e),e[bi]=null,e[An]=null}function hI(n,e,t,i,r,s){i[bi]=r,i[An]=e,Od(n,i,t,1,r,s)}function kx(n,e){e[ji].changeDetectionScheduler?.notify(9),Od(n,e,e[qt],2,null,null)}function pI(n){let e=n[Po];if(!e)return Wm(n[Be],n);for(;e;){let t=null;if(Br(e))t=e[Po];else{let i=e[En];i&&(t=i)}if(!t){for(;e&&!e[ui]&&e!==n;)Br(e)&&Wm(e[Be],e),e=e[Bt];e===null&&(e=n),Br(e)&&Wm(e[Be],e),t=e&&e[ui]}e=t}}function Ig(n,e){let t=n[ks],i=t.indexOf(e);t.splice(i,1)}function Ag(n,e){if(Bs(e))return;let t=e[qt];t.destroyNode&&Od(n,e,t,3,null,null),pI(e)}function Wm(n,e){if(Bs(e))return;let t=Le(null);try{e[je]&=-129,e[je]|=256,e[Jn]&&xs(e[Jn]),gI(n,e),mI(n,e),e[Be].type===1&&e[qt].destroy();let i=e[mr];if(i!==null&&di(e[Bt])){i!==e[Bt]&&Ig(i,e);let r=e[Wi];r!==null&&r.detachView(n)}Jm(e)}finally{Le(t)}}function mI(n,e){let t=n.cleanup,i=e[No];if(t!==null)for(let o=0;o<t.length-1;o+=2)if(typeof t[o]=="string"){let a=t[o+3];a>=0?i[a]():i[-a].unsubscribe(),o+=2}else{let a=i[t[o+1]];t[o].call(a)}i!==null&&(e[No]=null);let r=e[ur];if(r!==null){e[ur]=null;for(let o=0;o<r.length;o++){let a=r[o];a()}}let s=e[fr];if(s!==null){e[fr]=null;for(let o of s)o.destroy()}}function gI(n,e){let t;if(n!=null&&(t=n.destroyHooks)!=null)for(let i=0;i<t.length;i+=2){let r=e[t[i]];if(!(r instanceof Ic)){let s=t[i+1];if(Array.isArray(s))for(let o=0;o<s.length;o+=2){let a=r[s[o]],c=s[o+1];bt(mt.LifecycleHookStart,a,c);try{c.call(a)}finally{bt(mt.LifecycleHookEnd,a,c)}}else{bt(mt.LifecycleHookStart,r,s);try{s.call(r)}finally{bt(mt.LifecycleHookEnd,r,s)}}}}}function yI(n,e,t){if(e===null)throw new Ce(510,!1);return vI(n,e.parent,t)}function vI(n,e,t){let i=e;for(;i!==null&&i.type&168;)e=i,i=e.parent;if(i===null)return t[bi];if(Hr(i)){let{encapsulation:r}=n.data[i.directiveStart+i.componentOffset];if(r===Ii.None||r===Ii.Emulated)return null}return wi(i,t)}function _I(n,e,t){return xI(n,e,t)}function EI(n,e,t){return n.type&40?wi(n,t):null}var xI=EI,zE;function Rg(n,e,t,i){let r=yI(n,i,e),s=e[qt],o=i.parent||e[An],a=_I(o,i,e);if(r!=null)if(Array.isArray(t))for(let c=0;c<t.length;c++)kE(s,r,t[c],a,!1);else kE(s,r,t,a,!1);zE!==void 0&&zE(s,i,e,t,r)}function Cc(n,e){if(e!==null){let t=e.type;if(t&3)return wi(e,n);if(t&4)return rg(-1,n[e.index]);if(t&8){let i=e.child;if(i!==null)return Cc(n,i);{let r=n[e.index];return di(r)?rg(-1,r):pn(r)}}else{if(t&128)return Cc(n,e.next);if(t&32)return Tg(e,n)()||pn(n[e.index]);{let i=Ux(n,e);if(i!==null){if(Array.isArray(i))return i[0];let r=hr(n[zn]);return Cc(r,i)}else return Cc(n,e.next)}}}return null}function Ux(n,e){if(e!==null){let i=n[zn][An],r=e.projection;return i.projection[r]}return null}function rg(n,e){let t=En+n+1;if(t<e.length){let i=e[t],r=i[Be].firstChild;if(r!==null)return Cc(i,r)}return e[Ur]}function Ng(n,e,t,i,r,s,o){for(;t!=null;){let a=i[Gi];if(t.type===128){t=t.next;continue}let c=i[t.index],l=t.type;if(o&&e===0&&(c&&Ho(pn(c),i),t.flags|=2),!bg(t))if(l&8)Ng(n,e,t.child,i,r,s,!1),Uo(e,n,a,r,c,t,s,i);else if(l&32){let u=Tg(t,i),d;for(;d=u();)Uo(e,n,a,r,d,t,s,i);Uo(e,n,a,r,c,t,s,i)}else l&16?MI(n,e,i,t,r,s):Uo(e,n,a,r,c,t,s,i);t=o?t.projectionNext:t.next}}function Od(n,e,t,i,r,s){n.type===3?SI(t,i,e,r,s):Ng(t,i,n.firstChild,e,r,s,!1)}function SI(n,e,t,i,r){let o=t[Be].firstChild,a=o.next,c=pn(t[o.index]),l=pn(t[a.index]),u=a.index+1,d=t[u];if(e===1||e===0)i!==null&&(d&&d.hasChildNodes()?Vs(n,i,d,r,!0):(Vs(n,i,c,r,!0),Vs(n,i,l,r,!0)));else if(e===2){if(d||(d=document.createDocumentFragment(),t[u]=d),c&&c.parentNode===d)return;let f=c;for(;f!==null;){let h=f.nextSibling;if(d.appendChild(f),f===l)break;f=h}}}function MI(n,e,t,i,r,s){let o=t[zn],c=o[An].projection[i.projection];if(Array.isArray(c))for(let l=0;l<c.length;l++){let u=c[l];Uo(e,n,t[Gi],r,u,i,s,t)}else{let l=c,u=o[Bt];xx(i)&&(l.flags|=128),Ng(n,e,l,u,r,s,!0)}}function bI(n,e,t,i,r,s,o){let a=i[Ur],c=pn(i);if(a!==c&&Uo(e,n,t,s,a,r,o),(i[je]&4)===0)for(let l=En;l<i.length;l++){let u=i[l];Od(u[Be],u,n,e,s,a)}}function wI(n,e,t,i,r){if(e)r?n.addClass(t,i):n.removeClass(t,i);else{let s=i.indexOf("-")===-1?void 0:Xi.DashCase;r==null?n.removeStyle(t,i,s):(typeof r=="string"&&r.endsWith("!important")&&(r=r.slice(0,-10),s|=Xi.Important),n.setStyle(t,i,r,s))}}function Pg(n,e,t,i,r,s,o,a,c,l,u){let d=nn+i,f=d+r,h=TI(d,f),g=typeof l=="function"?l():l;return h[Be]={type:n,blueprint:h,template:t,queries:null,viewQuery:a,declTNode:e,data:h.slice().fill(null,d),bindingStartIndex:d,expandoStartIndex:f,hostBindingOpCodes:null,firstCreatePass:!0,firstUpdatePass:!0,staticViewQueries:!1,staticContentQueries:!1,preOrderHooks:null,preOrderCheckHooks:null,contentHooks:null,contentCheckHooks:null,viewHooks:null,viewCheckHooks:null,destroyHooks:null,cleanup:null,contentQueries:null,components:null,directiveRegistry:typeof s=="function"?s():s,pipeRegistry:typeof o=="function"?o():o,firstChild:null,schemas:c,consts:g,incompleteFirstPass:!1,ssrId:u}}function TI(n,e){let t=[];for(let i=0;i<e;i++)t.push(i<n?null:Yi);return t}function CI(n){let e=n.tView;return e===null||e.incompleteFirstPass?n.tView=Pg(1,null,n.template,n.decls,n.vars,n.directiveDefs,n.pipeDefs,n.viewQuery,n.schemas,n.consts,n.id):e}function Og(n,e,t,i,r,s,o,a,c,l,u){let d=e.blueprint.slice();return d[bi]=r,d[je]=i|4|128|8|64|1024,(l!==null||n&&n[je]&2048)&&(d[je]|=2048),wm(d),d[Bt]=d[kr]=n,d[tn]=t,d[ji]=o||n&&n[ji],d[qt]=a||n&&n[qt],d[Gi]=c||n&&n[Gi]||null,d[An]=s,d[_c]=BD(),d[Ro]=u,d[Em]=l,d[zn]=e.type==2?n[zn]:d,d}function DI(n,e,t){let i=wi(e,n),r=CI(t),s=n[ji].rendererFactory,o=Lg(n,Og(n,r,null,Bx(t),i,e,null,s.createRenderer(i,t),null,null,null));return n[e.index]=o}function Bx(n){let e=16;return n.onPush&&(e=64),e}function Hx(n,e,t,i){if(t===0)return-1;let r=e.length;for(let s=0;s<t;s++)e.push(i),n.blueprint.push(i),n.data.push(null);return r}function Lg(n,e){return n[Po]?n[_m][ui]=e:n[Po]=e,n[_m]=e,e}function Gn(n=1){Vx(Ti(),Mt(),Hs()+n,!1)}function Vx(n,e,t,i){if(!i)if((e[je]&3)===3){let s=n.preOrderCheckHooks;s!==null&&fd(e,s,t)}else{let s=n.preOrderHooks;s!==null&&hd(e,s,0,t)}zr(t)}var Ld=(function(n){return n[n.None=0]="None",n[n.SignalBased=1]="SignalBased",n[n.HasDecoratorInputTransform=2]="HasDecoratorInputTransform",n})(Ld||{});function sg(n,e,t,i){let r=Le(null);try{let[s,o,a]=n.inputs[t],c=null;(o&Ld.SignalBased)!==0&&(c=e[s][_n]),c!==null&&c.transformFn!==void 0?i=c.transformFn(i):a!==null&&(i=a.call(e,i)),n.setInput!==null?n.setInput(e,c,i,t,s):ax(e,c,s,i)}finally{Le(r)}}function zx(n,e,t,i,r){let s=Hs(),o=i&2;try{zr(-1),o&&e.length>nn&&Vx(n,e,nn,!1);let a=o?mt.TemplateUpdateStart:mt.TemplateCreateStart;bt(a,r,t),t(i,r)}finally{zr(s);let a=o?mt.TemplateUpdateEnd:mt.TemplateCreateEnd;bt(a,r,t)}}function II(n,e,t){Gx(n,e,t),(t.flags&64)===64&&jx(n,e,t)}function Fg(n,e,t=wi){let i=e.localNames;if(i!==null){let r=e.index+1;for(let s=0;s<i.length;s+=2){let o=i[s+1],a=o===-1?t(e,n):n[o];n[r++]=a}}}function AI(n,e,t,i){let s=i.get(Dx,Cx)||t===Ii.ShadowDom||t===Ii.ExperimentalIsolatedShadowDom,o=n.selectRootElement(e,s);return RI(o),o}function RI(n){NI(n)}var NI=()=>null;function PI(n,e,t,i,r,s){if(n.type&3){let o=wi(n,e);i=s!=null?s(i,n.value||"",t):i,i=OI(t,o,i),r.setProperty(o,t,i)}else n.type&12}function OI(n,e,t,i=!1){return n==="src"&&(e.tagName==="IMG"||e.tagName==="VIDEO")?t==null?i?t:"":Sd(t):t}function Gx(n,e,t){let i=t.directiveStart,r=t.directiveEnd;Hr(t)&&DI(e,t,n.data[i+t.componentOffset]),n.firstCreatePass||px(t,e);let s=t.initialInputs;for(let o=i;o<r;o++){let a=n.data[o],c=Ed(e,n,o,t);if(Ho(c,e),s!==null&&kI(e,o-i,c,a,t,s),Us(a)){let l=$i(t.index,e);l[tn]=Ed(e,n,o,t)}}}function jx(n,e,t){let i=t.directiveStart,r=t.directiveEnd,s=t.index,o=lE();try{zr(s);for(let a=i;a<r;a++){let c=n.data[a],l=e[a];ed(a),(c.hostBindings!==null||c.hostVars!==0||c.hostAttrs!==null)&&LI(c,l)}}finally{zr(-1),ed(o)}}function LI(n,e){n.hostBindings!==null&&n.hostBindings(1,e)}function FI(n,e){let t=n.directiveRegistry,i=null;if(t)for(let r=0;r<t.length;r++){let s=t[r];iI(e,s.selectors,!1)&&(i??=[],Us(s)?i.unshift(s):i.push(s))}return i}function kI(n,e,t,i,r,s){let o=s[e];if(o!==null)for(let a=0;a<o.length;a+=2){let c=o[a],l=o[a+1];sg(i,t,c,l)}}function Wx(n,e,t,i,r){let s=nn+t,o=e[Be],a=r(o,e,n,i,t);e[s]=a,Fo(n,!0);let c=n.type===2;return c?(Px(e[qt],a,n),(J_()===0||Wu(n))&&Ho(a,e),Q_()):Ho(a,e),rd()&&(!c||!bg(n))&&Rg(o,e,a,n),n}function $x(n){let e=n;return Pm()?iE():(e=e.parent,Fo(e,!1)),e}function UI(n,e){let t=n[Gi];if(!t)return;let i;try{i=t.get(Ci,null)}catch{i=null}i?.(e)}function qx(n,e,t,i,r){let s=n.inputs?.[i],o=n.hostDirectiveInputs?.[i],a=!1;if(o)for(let c=0;c<o.length;c+=2){let l=o[c],u=o[c+1],d=e.data[l];sg(d,t[l],u,r),a=!0}if(s)for(let c of s){let l=t[c],u=e.data[c];sg(u,l,i,r),a=!0}return a}function BI(n,e){let t=$i(e,n),i=t[Be];HI(i,t);let r=t[bi];r!==null&&t[Ro]===null&&(t[Ro]=eg(r,t[Gi])),bt(mt.ComponentStart);try{kg(i,t,t[tn])}finally{bt(mt.ComponentEnd,t[tn])}}function HI(n,e){for(let t=e.length;t<n.blueprint.length;t++)e.push(n.blueprint[t])}function kg(n,e,t){nd(e);try{let i=n.viewQuery;i!==null&&tg(1,i,t);let r=n.template;r!==null&&zx(n,e,r,1,t),n.firstCreatePass&&(n.firstCreatePass=!1),e[Wi]?.finishViewCreation(n),n.staticContentQueries&&Ix(n,e),n.staticViewQueries&&tg(2,n.viewQuery,t);let s=n.components;s!==null&&VI(e,s)}catch(i){throw n.firstCreatePass&&(n.incompleteFirstPass=!0,n.firstCreatePass=!1),i}finally{e[je]&=-5,id()}}function VI(n,e){for(let t=0;t<e.length;t++)BI(n,e[t])}function Xx(n,e,t,i){let r=Le(null);try{let s=e.tView,o=Og(n,s,t,16,null,e,null,null,i?.injector??null,i?.embeddedViewInjector??null,i?.dehydratedView??null),a=n[e.index];o[mr]=a;let c=n[Wi];return c!==null&&(o[Wi]=c.createEmbeddedView(s)),kg(s,o,t),o}finally{Le(r)}}function og(n,e){return!e||e.firstChild===null||xx(n)}function Ac(n,e,t,i,r=!1){if(n.type===3){let s=n.firstChild,o=s.next,a=pn(e[s.index]),c=pn(e[o.index]),l=a;for(;l!==null&&(i.push(l),l!==c);)l=l.nextSibling;return i}for(;t!==null;){if(t.type===128){t=r?t.projectionNext:t.next;continue}let s=e[t.index];if(s!==null)if(di(s)){let a=s[Ur];a!==s[bi]&&i.push(pn(s)),s[je]&4||Yx(s,i),i.push(a)}else i.push(pn(s));let o=t.type;if(o&8)Ac(n,e,t.child,i);else if(o&32){let a=Tg(t,e),c;for(;c=a();)i.push(c)}else if(o&16){let a=Ux(e,t);if(Array.isArray(a))i.push(...a);else{let c=hr(e[zn]);Ac(c[Be],c,a,i,!0)}}t=r?t.projectionNext:t.next}return i}function Yx(n,e){for(let t=En;t<n.length;t++){let i=n[t],r=i[Be].firstChild;r!==null&&Ac(i[Be],i,r,e)}}function Zx(n){if(n[ju]!==null){for(let e of n[ju])e.impl.addSequence(e);n[ju].length=0}}var Kx=[];function zI(n){return n[Jn]??GI(n)}function GI(n){let e=Kx.pop()??Object.create(WI);return e.lView=n,e}function jI(n){n.lView[Jn]!==n&&(n.lView=null,Kx.push(n))}var WI=at(he({},vs),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{Lo(n.lView)},consumerOnSignalRead(){this.lView[Jn]=this}});function $I(n){let e=n[Jn]??Object.create(qI);return e.lView=n,e}var qI=at(he({},vs),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{let e=hr(n.lView);for(;e&&!Jx(e[Be]);)e=hr(e);e&&Tm(e)},consumerOnSignalRead(){this.lView[Jn]=this}});function Jx(n){return n.type!==2}function Qx(n){if(n[fr]===null)return;let e=!0;for(;e;){let t=!1;for(let i of n[fr])if(i.dirty&&(t=!0,i.zone===null||Zone.current===i.zone?i.run():i.zone.run(()=>i.run()),n[fr]===null))return;e=t&&!!(n[je]&4096)}}var XI=100;function eS(n,e=0){let i=n[ji].rendererFactory,r=!1;r||i.begin?.();try{YI(n,e)}finally{r||i.end?.()}}function YI(n,e){let t=Om();try{fc(!0),ag(n,e);let i=0;for(;Sc(n);){if(i===XI)throw new Ce(103,!1);i++,ag(n,1)}}finally{fc(t)}}function ZI(n,e,t,i){if(Bs(e))return;let r=e[je],s=!1,o=!1;nd(e);let a=!0,c=null,l=null;s||(Jx(n)?(l=zI(e),c=Es(l)):iu()===null?(a=!1,l=$I(e),c=Es(l)):e[Jn]&&(xs(e[Jn]),e[Jn]=null));try{wm(e),sE(n.bindingStartIndex),t!==null&&zx(n,e,t,2,i);let u=(r&3)===3;if(!s)if(u){let h=n.preOrderCheckHooks;h!==null&&fd(e,h,null)}else{let h=n.preOrderHooks;h!==null&&hd(e,h,0,null),Gm(e,0)}if(o||KI(e),Qx(e),nS(e,0),n.contentQueries!==null&&Ix(n,e),!s)if(u){let h=n.contentCheckHooks;h!==null&&fd(e,h)}else{let h=n.contentHooks;h!==null&&hd(e,h,1),Gm(e,1)}QI(n,e);let d=n.components;d!==null&&rS(e,d,0);let f=n.viewQuery;if(f!==null&&tg(2,f,i),!s)if(u){let h=n.viewCheckHooks;h!==null&&fd(e,h)}else{let h=n.viewHooks;h!==null&&hd(e,h,2),Gm(e,2)}if(n.firstUpdatePass===!0&&(n.firstUpdatePass=!1),e[Gu]){for(let h of e[Gu])h();e[Gu]=null}s||(Zx(e),e[je]&=-73)}catch(u){tS(e,u,!s)}finally{l!==null&&(go(l,c),a&&jI(l)),id()}}function tS(n,e,t=!1){let i=!1,r=e,s=n,o=Le(null);try{for(;s!==null;){if(di(s)){s=s[Bt];continue}let a=s[Ec];if(a)try{let c=n[zn][tn],l=c?.constructor,u={declarationInstance:c,declarationType:l,caughtBy:a},d=Le(null);try{a(ME(r),u)}finally{Le(d)}i=!0;break}catch(c){r=c}s=s[Bt]}}finally{Le(o)}if(!i)throw t&&Lo(n),r}function nS(n,e){for(let t=Mx(n);t!==null;t=bx(t))for(let i=En;i<t.length;i++){let r=t[i];iS(r,e)}}function KI(n){for(let e=Mx(n);e!==null;e=bx(e)){if(!(e[je]&2))continue;let t=e[ks];for(let i=0;i<t.length;i++){let r=t[i];Tm(r)}}}function JI(n,e,t){bt(mt.ComponentStart);let i=$i(e,n);try{iS(i,t)}finally{bt(mt.ComponentEnd,i[tn])}}function iS(n,e){Xu(n)&&ag(n,e)}function ag(n,e){let i=n[Be],r=n[je],s=n[Jn],o=!!(e===0&&r&16);if(o||=!!(r&64&&e===0),o||=!!(r&1024),o||=!!(s?.dirty&&rc(s)),o||=!1,s&&(s.dirty=!1),n[je]&=-5121,o)ZI(i,n,i.template,n[tn]);else if(r&4096){let a=Le(null);try{try{Qx(n)}catch(l){tS(n,l,!0)}nS(n,1);let c=i.components;c!==null&&rS(n,c,1),Zx(n)}finally{Le(a)}}}function rS(n,e,t){for(let i=0;i<e.length;i++)JI(n,e[i],t)}function QI(n,e){let t=n.hostBindingOpCodes;if(t!==null)try{for(let i=0;i<t.length;i++){let r=t[i];if(r<0)zr(~r);else{let s=r,o=t[++i],a=t[++i];cE(o,s);let c=e[s];bt(mt.HostBindingsUpdateStart,c);try{a(2,c)}finally{bt(mt.HostBindingsUpdateEnd,c)}}}}finally{zr(-1)}}function Ug(n,e){let t=Om()?64:1088;for(n[ji].changeDetectionScheduler?.notify(e);n;){n[je]|=t;let i=hr(n);if(Oo(n)&&!i)return n;n=i}return null}function sS(n,e,t,i){return[n,!0,0,e,null,i,null,t,null,null]}function eA(n,e){let t=En+e;if(t<n.length)return n[t]}function oS(n,e,t,i=!0){let r=e[Be];if(nA(r,e,n,t),i){let o=rg(t,n),a=e[qt],c=a.parentNode(n[Ur]);c!==null&&hI(r,n[An],a,e,c,o)}let s=e[Ro];s!==null&&s.firstChild!==null&&(s.firstChild=null)}function tA(n,e){let t=bd(n,e);return t!==void 0&&Ag(t[Be],t),t}function bd(n,e){if(n.length<=En)return;let t=En+e,i=n[t];if(i){let r=i[mr];r!==null&&r!==n&&Ig(r,i),e>0&&(n[t-1][ui]=i[ui]);let s=gc(n,En+e);fI(i[Be],i);let o=s[Wi];o!==null&&o.detachView(s[Be]),i[Bt]=null,i[ui]=null,i[je]&=-129}return i}function nA(n,e,t,i){let r=En+i,s=t.length;i>0&&(t[r-1][ui]=e),i<s-En?(e[ui]=t[r],pm(t,En+i,e)):(t.push(e),e[ui]=null),e[Bt]=t;let o=e[mr];o!==null&&t!==o&&aS(o,e);let a=e[Wi];a!==null&&a.insertView(n),Yu(e),e[je]|=128}function aS(n,e){let t=n[ks],i=e[Bt];if(Br(i))n[je]|=2;else{let r=i[Bt][zn];e[zn]!==r&&(n[je]|=2)}t===null?n[ks]=[e]:t.push(e)}var jr=class{_lView;_cdRefInjectingView;_appRef=null;_attachedToViewContainer=!1;exhaustive;get rootNodes(){let e=this._lView,t=e[Be];return Ac(t,e,t.firstChild,[])}constructor(e,t){this._lView=e,this._cdRefInjectingView=t}get context(){return this._lView[tn]}set context(e){this._lView[tn]=e}get destroyed(){return Bs(this._lView)}destroy(){if(this._appRef)this._appRef.detachView(this);else if(this._attachedToViewContainer){let e=this._lView[Bt];if(di(e)){let t=e[xc],i=t?t.indexOf(this):-1;i>-1&&(bd(e,i),gc(t,i))}this._attachedToViewContainer=!1}Ag(this._lView[Be],this._lView)}onDestroy(e){Zu(this._lView,e)}markForCheck(){Ug(this._cdRefInjectingView||this._lView,4)}detach(){this._lView[je]&=-129}reattach(){Yu(this._lView),this._lView[je]|=128}detectChanges(){this._lView[je]|=1024,eS(this._lView)}checkNoChanges(){}attachToViewContainerRef(){if(this._appRef)throw new Ce(902,!1);this._attachedToViewContainer=!0}detachFromAppRef(){this._appRef=null;let e=Oo(this._lView),t=this._lView[mr];t!==null&&!e&&Ig(t,this._lView),kx(this._lView[Be],this._lView)}attachToAppRef(e){if(this._attachedToViewContainer)throw new Ce(902,!1);this._appRef=e;let t=Oo(this._lView),i=this._lView[mr];i!==null&&!t&&aS(i,this._lView),Yu(this._lView)}};var Vo=(()=>{class n{_declarationLView;_declarationTContainer;elementRef;static __NG_ELEMENT_ID__=iA;constructor(t,i,r){this._declarationLView=t,this._declarationTContainer=i,this.elementRef=r}get ssrId(){return this._declarationTContainer.tView?.ssrId||null}createEmbeddedView(t,i){return this.createEmbeddedViewImpl(t,i)}createEmbeddedViewImpl(t,i,r){let s=Xx(this._declarationLView,this._declarationTContainer,t,{embeddedViewInjector:i,dehydratedView:r});return new jr(s)}}return n})();function iA(){return Bg(fi(),Mt())}function Bg(n,e){return n.type&4?new Vo(e,n,Go(n,e)):null}function Fd(n,e,t,i,r){let s=n.data[e];if(s===null)s=rA(n,e,t,i,r),aE()&&(s.flags|=32);else if(s.type&64){s.type=t,s.value=i,s.attrs=r;let o=nE();s.injectorIndex=o===null?-1:o.injectorIndex}return Fo(s,!0),s}function rA(n,e,t,i,r){let s=Nm(),o=Pm(),a=o?s:s&&s.parent,c=n.data[e]=oA(n,a,t,e,i,r);return sA(n,c,s,o),c}function sA(n,e,t,i){n.firstChild===null&&(n.firstChild=e),t!==null&&(i?t.child==null&&e.parent!==null&&(t.child=e):t.next===null&&(t.next=e,e.prev=t))}function oA(n,e,t,i,r,s){let o=e?e.injectorIndex:-1,a=0;return tE()&&(a|=128),{type:t,index:i,insertBeforeIndex:null,injectorIndex:o,directiveStart:-1,directiveEnd:-1,directiveStylingLast:-1,componentOffset:-1,controlDirectiveIndex:-1,customControlIndex:-1,propertyBindings:null,flags:a,providerIndexes:0,value:r,namespace:km(),attrs:s,mergedAttrs:null,localNames:null,initialInputs:null,inputs:null,hostDirectiveInputs:null,outputs:null,hostDirectiveOutputs:null,directiveToIndex:null,tView:null,next:null,prev:null,projectionNext:null,child:null,parent:e,projection:null,styles:null,stylesWithoutHost:null,residualStyles:void 0,classes:null,classesWithoutHost:null,residualClasses:void 0,classBindings:0,styleBindings:0}}var aA=()=>null,cA=()=>null;function GE(n,e){return aA(n,e)}function lA(n,e,t){return cA(n,e,t)}var cS=class{},zs=class{};var lS=(()=>{class n{static \u0275prov=ct({token:n,providedIn:"root",factory:()=>null})}return n})();function uS(n){return n.debugInfo?.className||n.type.name||null}var md={},wd=class{injector;parentInjector;constructor(e,t){this.injector=e,this.parentInjector=t}get(e,t,i){let r=this.injector.get(e,md,i);return r!==md||t===md?r:this.parentInjector.get(e,t,i)}};function uA(n,e,t){return n[e]=t}function Oc(n,e,t){if(t===Yi)return!1;let i=n[e];return Object.is(i,t)?!1:(n[e]=t,!0)}function dA(n,e,t){return function i(r){let s=i.__ngNativeEl__;s!==void 0&&VD(r,s);let o=Hr(n)?$i(n.index,e):e;Ug(o,5);let a=e[tn],c=jE(e,a,t,r),l=i.__ngNextListenerFn__;for(;l;)c=jE(e,a,l,r)&&c,l=l.__ngNextListenerFn__;return c}}function jE(n,e,t,i){let r=Le(null);try{return bt(mt.OutputStart,e,t),t(i)!==!1}catch(s){return UI(n,s),!1}finally{bt(mt.OutputEnd,e,t),Le(r)}}function fA(n,e,t,i,r,s,o,a){let c=Wu(n),l=!1,u=null;if(!i&&c&&(u=pA(e,t,s,n.index)),u!==null){let d=u.__ngLastListenerFn__||u;d.__ngNextListenerFn__=o,u.__ngLastListenerFn__=o,l=!0}else{let d=wi(n,t),f=i?i(d):d;GD(t,f,s,a),i||(a.__ngNativeEl__=d);let h=r.listen(f,s,a);if(!hA(s)){let g=i?E=>i(pn(E[n.index])):n.index;mA(g,e,t,s,a,h,!1)}}return l}function hA(n){return n.startsWith("animation")||n.startsWith("transition")}function pA(n,e,t,i){let r=n.cleanup;if(r!=null)for(let s=0;s<r.length-1;s+=2){let o=r[s];if(o===t&&r[s+1]===i){let a=e[No],c=r[s+2];return a&&a.length>c?a[c]:null}typeof o=="string"&&(s+=2)}return null}function mA(n,e,t,i,r,s,o){let a=e.firstCreatePass?Dm(e):null,c=Cm(t),l=c.length;c.push(r,s),a&&a.push(i,n,l,(l+1)*(o?-1:1))}var cg=Symbol("BINDING");var qs=new Fe("");function Td(n,e,t){let i=t?n.styles:null,r=t?n.classes:null,s=0;if(e!==null)for(let o=0;o<e.length;o++){let a=e[o];if(typeof a=="number")s=a;else if(s==1)r=sm(r,a);else if(s==2){let c=a,l=e[++o];i=sm(i,c+": "+l+";")}}t?n.styles=i:n.stylesWithoutHost=i,t?n.classes=r:n.classesWithoutHost=r}function Lc(n,e=0){let t=Mt();if(t===null)return Ze(n,e);let i=fi();return vx(i,t,Zn(n),e)}function gA(n,e,t,i,r){let s=i===null?null:{"":-1},o=r(n,t);if(o!==null){let a=o,c=null,l=null;for(let u of o)if(u.resolveHostDirectives!==null){[a,c,l]=u.resolveHostDirectives(o);break}_A(n,e,t,a,s,c,l)}s!==null&&i!==null&&yA(t,i,s)}function yA(n,e,t){let i=n.localNames=[];for(let r=0;r<e.length;r+=2){let s=t[e[r+1]];if(s==null)throw new Ce(-301,!1);i.push(e[r],s)}}function vA(n,e,t){e.componentOffset=t,(n.components??=[]).push(e.index)}function _A(n,e,t,i,r,s,o){let a=i.length,c=null;for(let f=0;f<a;f++){let h=i[f];c===null&&Us(h)&&(c=h,vA(n,t,f)),AD(px(t,e),n,h.type)}wA(t,n.data.length,a),c?.viewProvidersResolver&&c.viewProvidersResolver(c);for(let f=0;f<a;f++){let h=i[f];h.providersResolver&&h.providersResolver(h)}let l=!1,u=!1,d=Hx(n,e,a,null);a>0&&(t.directiveToIndex=new Map);for(let f=0;f<a;f++){let h=i[f];if(t.mergedAttrs=Pd(t.mergedAttrs,h.hostAttrs),xA(n,t,e,d,h),bA(d,h,r),o!==null&&o.has(h)){let[E,p]=o.get(h);t.directiveToIndex.set(h.type,[d,E+t.directiveStart,p+t.directiveStart])}else(s===null||!s.has(h))&&t.directiveToIndex.set(h.type,d);h.contentQueries!==null&&(t.flags|=4),(h.hostBindings!==null||h.hostAttrs!==null||h.hostVars!==0)&&(t.flags|=64);let g=h.type.prototype;!l&&(g.ngOnChanges||g.ngOnInit||g.ngDoCheck)&&((n.preOrderHooks??=[]).push(t.index),l=!0),!u&&(g.ngOnChanges||g.ngDoCheck)&&((n.preOrderCheckHooks??=[]).push(t.index),u=!0),d++}EA(n,t,s)}function EA(n,e,t){for(let i=e.directiveStart;i<e.directiveEnd;i++){let r=n.data[i];if(t===null||!t.has(r))WE(0,e,r,i),WE(1,e,r,i),qE(e,i,!1);else{let s=t.get(r);$E(0,e,s,i),$E(1,e,s,i),qE(e,i,!0)}}}function WE(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let s in r)if(Object.hasOwn(r,s)){let o;n===0?(o=e.inputs??={},dS(e,s)):o=e.outputs??={},o[s]??=[],o[s].push(i)}}function $E(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let s in r)if(Object.hasOwn(r,s)){let o=r[s],a;n===0?(a=e.hostDirectiveInputs??={},dS(e,o)):a=e.hostDirectiveOutputs??={},a[o]??=[],a[o].push(i,s)}}function dS(n,e){e==="class"?n.flags|=8:e==="style"&&(n.flags|=16)}function qE(n,e,t){let{attrs:i,inputs:r,hostDirectiveInputs:s}=n;if(i===null||!t&&r===null||t&&s===null||wg(n)){n.initialInputs??=[],n.initialInputs.push(null);return}let o=null,a=0;for(;a<i.length;){let c=i[a];if(c===0){a+=4;continue}else if(c===5){a+=2;continue}else if(typeof c=="number")break;if(!t&&Object.hasOwn(r,c)){let l=r[c];for(let u of l)if(u===e){o??=[],o.push(c,i[a+1]);break}}else if(t&&Object.hasOwn(s,c)){let l=s[c];for(let u=0;u<l.length;u+=2)if(l[u]===e){o??=[],o.push(l[u+1],i[a+1]);break}}a+=2}n.initialInputs??=[],n.initialInputs.push(o)}function xA(n,e,t,i,r){n.data[i]=r;let s=r.factory||(r.factory=Is(r.type,!0)),o=new Ic(s,Us(r),Lc,null);n.blueprint[i]=o,t[i]=o,SA(n,e,i,Hx(n,t,r.hostVars,Yi),r)}function SA(n,e,t,i,r){let s=r.hostBindings;if(s){let o=n.hostBindingOpCodes;o===null&&(o=n.hostBindingOpCodes=[]);let a=~e.index;MA(o)!=a&&o.push(a),o.push(t,i,s)}}function MA(n){let e=n.length;for(;e>0;){let t=n[--e];if(typeof t=="number"&&t<0)return t}return 0}function bA(n,e,t){if(t){if(e.exportAs)for(let i=0;i<e.exportAs.length;i++)t[e.exportAs[i]]=n;Us(e)&&(t[""]=n)}}function wA(n,e,t){n.flags|=1,n.directiveStart=e,n.directiveEnd=e+t,n.providerIndexes=e}function fS(n,e,t,i,r,s,o,a){let c=e[Be],l=c.consts,u=Vr(l,o),d=Fd(c,n,t,i,u);return s&&gA(c,e,d,Vr(l,a),r),d.mergedAttrs=Pd(d.mergedAttrs,d.attrs),d.attrs!==null&&Td(d,d.attrs,!1),d.mergedAttrs!==null&&Td(d,d.mergedAttrs,!0),c.queries!==null&&c.queries.elementStart(c,d),d}function hS(n,e){_D(n,e),xm(e)&&n.queries.elementEnd(e)}function TA(n,e,t,i,r,s){let o=e.consts,a=Vr(o,r),c=Fd(e,n,t,i,a);if(c.mergedAttrs=Pd(c.mergedAttrs,c.attrs),s!=null){let l=Vr(o,s);c.localNames=[];for(let u=0;u<l.length;u+=2)c.localNames.push(l[u],-1)}return c.attrs!==null&&Td(c,c.attrs,!1),c.mergedAttrs!==null&&Td(c,c.mergedAttrs,!0),e.queries!==null&&e.queries.elementStart(e,c),c}var Tc=void 0;function CA(n){let e=Math.floor(Math.abs(n)),t=n.toString().replace(/^[^.]*\.?/,"").length;return e===1&&t===0?1:5}var DA=["en",[["a","p"],["AM","PM"]],[["AM","PM"]],[["S","M","T","W","T","F","S"],["Sun","Mon","Tue","Wed","Thu","Fri","Sat"],["Sunday","Monday","Tuesday","Wednesday","Thursday","Friday","Saturday"],["Su","Mo","Tu","We","Th","Fr","Sa"]],Tc,[["J","F","M","A","M","J","J","A","S","O","N","D"],["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"],["January","February","March","April","May","June","July","August","September","October","November","December"]],Tc,[["B","A"],["BC","AD"],["Before Christ","Anno Domini"]],0,[6,0],["M/d/yy","MMM d, y","MMMM d, y","EEEE, MMMM d, y"],["h:mm\u202Fa","h:mm:ss\u202Fa","h:mm:ss\u202Fa z","h:mm:ss\u202Fa zzzz"],["{1}, {0}",Tc,Tc,Tc],[".",",",";","%","+","-","E","\xD7","\u2030","\u221E","NaN",":"],["#,##0.###","#,##0%","\xA4#,##0.00","#E0"],"USD","$","US Dollar",{},"ltr",CA],$m=Object.create(null);function kd(n){let e=IA(n),t=XE(e);if(t)return t;let i=e.split("-")[0];if(t=XE(i),t)return t;if(i==="en")return DA;throw new Ce(701,!1)}function XE(n){if(!(n in $m)){let e=Os.ng&&Os.ng.common&&Os.ng.common.locales&&Os.ng.common.locales[n];return e!==void 0&&($m[n]=e),e}return $m[n]}var Wo={LocaleId:0,DayPeriodsFormat:1,DayPeriodsStandalone:2,DaysFormat:3,DaysStandalone:4,MonthsFormat:5,MonthsStandalone:6,Eras:7,FirstDayOfWeek:8,WeekendRange:9,DateFormat:10,TimeFormat:11,DateTimeFormat:12,NumberSymbols:13,NumberFormats:14,CurrencyCode:15,CurrencySymbol:16,CurrencyName:17,Currencies:18,Directionality:19,PluralCase:20,ExtraData:21};function IA(n){return n.toLowerCase().replace(/_/g,"-")}var Hg="en-US";function AA(){return typeof $localize<"u"&&$localize.locale||Hg}var Fc=new Fe("",{factory:()=>ae(Fc,{optional:!0,skipSelf:!0})||AA()});var pS=typeof ShadowRoot<"u",RA=typeof Document<"u";function NA(n){return Object.keys(n).map(e=>{let[t,i,r]=n[e],s={propName:t,templateName:e,isSignal:(i&Ld.SignalBased)!==0};return r&&(s.transform=r),s})}function PA(n){return Object.keys(n).map(e=>({propName:n[e],templateName:e}))}function OA(n,e,t){let i=e instanceof fn?e:e?.injector;return i&&n.getStandaloneInjector!==null&&(i=n.getStandaloneInjector(i)||i),i?new wd(t,i):t}function LA(n){let e=n.get(zs,null);if(e===null)throw new Ce(407,!1);let t=n.get(lS,null),i=n.get(Rs,null),r=n.get(jo,null,{optional:!0});return{rendererFactory:e,sanitizer:t,changeDetectionScheduler:i,ngReflect:!1,tracingService:r,locale:n.get(Fc,Hg)}}function FA(n,e,t){let i=mS(n);return Rx(e,i,i==="svg"?$u:i==="math"?Sm:t)}function kA(n){if((n&&"localName"in n&&typeof n.localName=="string"?n.localName:n?.tagName)?.toLowerCase()==="script")throw new Ce(905,!1)}function mS(n){return(n.selectors[0][0]||"div").toLowerCase()}var Rc=class{componentDef;ngModule;selector;componentType;ngContentSelectors;isBoundToModule;cachedInputs=null;cachedOutputs=null;get inputs(){return this.cachedInputs??=NA(this.componentDef.inputs),this.cachedInputs}get outputs(){return this.cachedOutputs??=PA(this.componentDef.outputs),this.cachedOutputs}constructor(e,t){this.componentDef=e,this.ngModule=t,this.componentType=e.type,this.selector=aI(e.selectors),this.ngContentSelectors=e.ngContentSelectors??[],this.isBoundToModule=!!t}create(e,t,i,r,s,o,a,c){bt(mt.DynamicComponentStart);let l=Le(null);try{let u=this.componentDef,d=OA(u,r||this.ngModule,e),f=LA(d),h=f.tracingService;return h&&h.componentCreate?h.componentCreate(uS(u),()=>this.createComponentRef(f,d,t,i,s,o,a,c)):this.createComponentRef(f,d,t,i,s,o,a,c)}finally{Le(l)}}createComponentRef(e,t,i,r,s,o,a,c){let l=this.componentDef,u=UA(r,l,o,s,c),d=e.rendererFactory.createRenderer(null,l),f=r?AI(d,r,l.encapsulation,t):FA(l,d,a??null);kA(f);let h=t.get(qs,null),g=BA(f,()=>t.get(Wt,null)??Tx());h&&h.addHost(g);let E=o?.some(YE)||s?.some(x=>typeof x!="function"&&x.bindings.some(YE)),p=Og(null,u,null,512|Bx(l),null,null,e,d,t,null,eg(f,t,!0));h&&pS&&g instanceof ShadowRoot&&Zu(p,()=>{h.removeHost(g)}),p[nn]=f,nd(p);let m=null;try{let x=fS(nn,p,2,"#host",()=>u.directiveRegistry,!0,0);Px(d,f,x),Ho(f,p),Gx(u,p,x),m=$i(x.index,p),r&&(m[Ro]=eg(f,m[Gi])),(x.flags&64)===64&&jx(u,p,x),Ax(u,x,p),hS(u,x),i!==void 0&&VA(x,this.ngContentSelectors,i),p[tn]=m[tn],kg(u,p,null)}catch(x){throw m!==null&&Jm(m),Jm(p),x}finally{bt(mt.DynamicComponentEnd),id()}return new Cd(this.componentType,p,!!E)}};function UA(n,e,t,i,r){let s=n?["ng-version","22.3.3"]:cI(e.selectors[0]),o=null,a=null,c=0;if(t)for(let d of t)c+=d[cg].requiredVars,d.create&&(d.targetIdx=0,(o??=[]).push(d)),d.update&&(d.targetIdx=0,(a??=[]).push(d));if(i)for(let d=0;d<i.length;d++){let f=i[d];if(typeof f!="function")for(let h of f.bindings){c+=h[cg].requiredVars;let g=d+1;h.create&&(h.targetIdx=g,(o??=[]).push(h)),h.update&&(h.targetIdx=g,(a??=[]).push(h))}}let l=[e];if(i)for(let d of i){let f=typeof d=="function"?d:d.type,h=Uu(f);l.push(h)}return Pg(0,null,HA(o,a),1,c,l,null,null,null,[s],null)}function BA(n,e){let t=n.getRootNode?.();return RA&&t instanceof Document?t.head:t&&pS&&t instanceof ShadowRoot?t:e().head}function HA(n,e){return!n&&!e?null:t=>{if(t&1&&n)for(let i of n)i.create();if(t&2&&e)for(let i of e)i.update()}}function YE(n){let e=n[cg].kind;return e==="input"||e==="twoWay"}var Cd=class extends cS{_rootLView;_hasInputBindings;instance;hostView;changeDetectorRef;componentType;location;previousInputValues=null;_tNode;constructor(e,t,i){super(),this._rootLView=t,this._hasInputBindings=i,this._tNode=qu(t[Be],nn),this.location=Go(this._tNode,t),this.instance=$i(this._tNode.index,t)[tn],this.hostView=this.changeDetectorRef=new jr(t,void 0),this.componentType=e}setInput(e,t){this._hasInputBindings;let i=this._tNode;if(this.previousInputValues??=new Map,this.previousInputValues.has(e)&&Object.is(this.previousInputValues.get(e),t))return;let r=this._rootLView,s=qx(i,r[Be],r,e,t);this.previousInputValues.set(e,t);let o=$i(i.index,r);Ug(o,1)}get injector(){return new gr(this._tNode,this._rootLView)}destroy(){this.hostView.destroy()}onDestroy(e){this.hostView.onDestroy(e)}};function VA(n,e,t){let i=n.projection=[];for(let r=0;r<e.length;r++){let s=t[r];i.push(s!=null&&s.length?Array.from(s):null)}}var Xs=(()=>{class n{static __NG_ELEMENT_ID__=zA}return n})();function zA(){let n=fi();return gS(n,Mt())}var lg=class n extends Xs{_lContainer;_hostTNode;_hostLView;constructor(e,t,i){super(),this._lContainer=e,this._hostTNode=t,this._hostLView=i}get element(){return Go(this._hostTNode,this._hostLView)}get injector(){return new gr(this._hostTNode,this._hostLView)}get parentInjector(){let e=xg(this._hostTNode,this._hostLView);if(dx(e)){let t=vd(e,this._hostLView),i=yd(e),r=t[Be].data[i+8];return new gr(r,t)}else return new gr(null,this._hostLView)}clear(){for(;this.length>0;)this.remove(this.length-1)}get(e){let t=ZE(this._lContainer);return t!==null&&t[e]||null}get length(){return this._lContainer.length-En}createEmbeddedView(e,t,i){let r,s,o;typeof i=="number"?r=i:i!=null&&(r=i.index,s=i.injector,o=i.onError);let a=GE(this._lContainer,e.ssrId),c=e.createEmbeddedViewImpl(t||{},s,a);return o&&(c._lView[Ec]=o),this.insertImpl(c,r,og(this._hostTNode,a)),c}createComponent(e,t,i,r,s,o,a){let c,l,u=t||{};c=u.index,i=u.injector,r=u.projectableNodes,s=u.environmentInjector||u.ngModuleRef,o=u.directives,a=u.bindings,l=u.onError;let d=new Rc(Ps(e)),f=i||this.parentInjector;if(!s&&d.ngModule==null){let x=this.parentInjector.get(fn,null);x&&(s=x)}let h=Ps(d.componentType??{}),g=GE(this._lContainer,h?.id??null),E=g?.firstChild??null,p=d.create(f,r,E,s,o,a,this._getHostElementNamespace());return l&&(p.hostView._lView[Ec]=l),this.insertImpl(p.hostView,c,og(this._hostTNode,g)),p}_getHostElementNamespace(){let e=yS(this._lContainer);if(!e||e.namespaceURI==null)return null;let t=WD[e.namespaceURI]??null;return t===$u&&e.tagName?.toLowerCase()==="foreignobject"?null:t}insert(e,t){return this.insertImpl(e,t,!0)}insertImpl(e,t,i){let r=e._lView;if(X_(r)){let a=this.indexOf(e);if(a!==-1)this.detach(a);else{let c=r[Bt],l=new n(c,c[An],c[Bt]);l.detach(l.indexOf(e))}}let s=this._adjustIndex(t),o=this._lContainer;return oS(o,r,s,i),e.attachToViewContainerRef(),pm(qm(o),s,e),e}move(e,t){return this.insert(e,t)}indexOf(e){let t=ZE(this._lContainer);return t!==null?t.indexOf(e):-1}remove(e){let t=this._adjustIndex(e,-1),i=bd(this._lContainer,t);i&&(gc(qm(this._lContainer),t),Ag(i[Be],i))}detach(e){let t=this._adjustIndex(e,-1),i=bd(this._lContainer,t);return i&&gc(qm(this._lContainer),t)!=null?new jr(i):null}_adjustIndex(e,t=0){return e??this.length+t}};function ZE(n){return n[xc]}function qm(n){return n[xc]||(n[xc]=[])}function gS(n,e){let t,i=e[n.index];return di(i)?t=i:(t=sS(i,e,null,n),e[n.index]=t,Lg(e,t)),jA(t,e,n,i),new lg(t,n,e)}function GA(n,e){let t=n[qt],i=t.createComment(""),r=wi(e,n),s=t.parentNode(r);return Vs(t,s,i,t.nextSibling(r),!1),i}function yS(n){let e=n[Bt],t=e[qt].parentNode(n[Ur]);if(t)return t;let i=n[An].parent;for(;i!==null&&!(i.type&2);)i=i.parent;if(i!==null)return wi(i,e);let r=e[mr];return r===null?null:yS(r)}var jA=qA,WA=()=>!1;function $A(n,e,t){return WA(n,e,t)}function qA(n,e,t,i){if(n[Ur])return;let r;t.type&8?r=pn(i):r=GA(e,t),n[Ur]=r}var ug=class n{queryList;matches=null;constructor(e){this.queryList=e}clone(){return new n(this.queryList)}setDirty(){this.queryList.setDirty()}},dg=class n{queries;constructor(e=[]){this.queries=e}createEmbeddedView(e){let t=e.queries;if(t!==null){let i=e.contentQueries!==null?e.contentQueries[0]:t.length,r=[];for(let s=0;s<i;s++){let o=t.getByIndex(s),a=this.queries[o.indexInDeclarationView];r.push(a.clone())}return new n(r)}return null}insertView(e){this.dirtyQueriesWithMatches(e)}detachView(e){this.dirtyQueriesWithMatches(e)}finishViewCreation(e){this.dirtyQueriesWithMatches(e)}dirtyQueriesWithMatches(e){for(let t=0;t<this.queries.length;t++)ES(e,t).matches!==null&&this.queries[t].setDirty()}},fg=class{flags;read;predicate;constructor(e,t,i=null){this.flags=t,this.read=i,typeof e=="string"?this.predicate=eR(e):this.predicate=e}},hg=class n{queries;constructor(e=[]){this.queries=e}elementStart(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].elementStart(e,t)}elementEnd(e){for(let t=0;t<this.queries.length;t++)this.queries[t].elementEnd(e)}embeddedTView(e){let t=null;for(let i=0;i<this.length;i++){let r=t!==null?t.length:0,s=this.getByIndex(i).embeddedTView(e,r);s&&(s.indexInDeclarationView=i,t!==null?t.push(s):t=[s])}return t!==null?new n(t):null}template(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].template(e,t)}getByIndex(e){return this.queries[e]}get length(){return this.queries.length}track(e){this.queries.push(e)}},pg=class n{metadata;matches=null;indexInDeclarationView=-1;crossesNgTemplate=!1;_declarationNodeIndex;_appliesToNextNode=!0;constructor(e,t=-1){this.metadata=e,this._declarationNodeIndex=t}elementStart(e,t){this.isApplyingToNode(t)&&this.matchTNode(e,t)}elementEnd(e){this._declarationNodeIndex===e.index&&(this._appliesToNextNode=!1)}template(e,t){this.elementStart(e,t)}embeddedTView(e,t){return this.isApplyingToNode(e)?(this.crossesNgTemplate=!0,this.addMatch(-e.index,t),new n(this.metadata)):null}isApplyingToNode(e){if(this._appliesToNextNode&&(this.metadata.flags&1)!==1){let t=this._declarationNodeIndex,i=e.parent;for(;i!==null&&i.type&8&&i.index!==t;)i=i.parent;return t===(i!==null?i.index:-1)}return this._appliesToNextNode}matchTNode(e,t){let i=this.metadata.predicate;if(Array.isArray(i))for(let r=0;r<i.length;r++){let s=i[r];this.matchTNodeWithReadOption(e,t,XA(t,s)),this.matchTNodeWithReadOption(e,t,pd(t,e,s,!1,!1))}else i===Vo?t.type&4&&this.matchTNodeWithReadOption(e,t,-1):this.matchTNodeWithReadOption(e,t,pd(t,e,i,!1,!1))}matchTNodeWithReadOption(e,t,i){if(i!==null){let r=this.metadata.read;if(r!==null)if(r===Ws||r===Xs||r===Kn||r===Vo&&t.type&4)this.addMatch(t.index,-2);else{let s=pd(t,e,r,!1,!1);s!==null&&this.addMatch(t.index,s)}else this.addMatch(t.index,i)}}addMatch(e,t){this.matches===null?this.matches=[e,t]:this.matches.push(e,t)}};function XA(n,e){let t=n.localNames;if(t!==null){for(let i=0;i<t.length;i+=2)if(t[i]===e)return t[i+1]}return null}function YA(n,e){return n.type&11?Go(n,e):n.type&4?Bg(n,e):null}function ZA(n,e,t,i){return t===-1?YA(e,n):t===-2?KA(n,e,i):Ed(n,n[Be],t,e)}function KA(n,e,t){if(t===Ws)return Go(e,n);if(t===Vo)return Bg(e,n);if(t===Xs)return gS(e,n);if(t===Kn)return new gr(e,n)}function vS(n,e,t,i){let r=e[Wi].queries[i];if(r.matches===null){let s=n.data,o=t.matches,a=[];for(let c=0;o!==null&&c<o.length;c+=2){let l=o[c];if(l<0)a.push(null);else{let u=s[l];a.push(ZA(e,u,o[c+1],t.metadata.read))}}r.matches=a}return r.matches}function mg(n,e,t,i){let r=n.queries.getByIndex(t),s=r.matches;if(s!==null){let o=vS(n,e,r,t);for(let a=0;a<s.length;a+=2){let c=s[a];if(c>0)i.push(o[a/2]);else{let l=s[a+1],u=e[-c];for(let d=En;d<u.length;d++){let f=u[d];f[mr]===f[Bt]&&mg(f[Be],f,l,i)}if(u[ks]!==null){let d=u[ks];for(let f=0;f<d.length;f++){let h=d[f];mg(h[Be],h,l,i)}}}}}return i}function _S(n,e){return n[Wi].queries[e].queryList}function JA(n,e,t){let i=new xd((t&4)===4);return K_(n,e,i,i.destroy),(e[Wi]??=new dg).queries.push(new ug(i))-1}function QA(n,e,t){let i=Ti();return i.firstCreatePass&&(tR(i,new fg(n,e,t),-1),(e&2)===2&&(i.staticViewQueries=!0)),JA(i,Mt(),e)}function eR(n){return n.split(",").map(e=>e.trim())}function tR(n,e,t){n.queries===null&&(n.queries=new hg),n.queries.track(new pg(e,t))}function ES(n,e){return n.queries.getByIndex(e)}function nR(n,e){let t=n[Be],i=ES(t,e);return i.crossesNgTemplate?mg(t,n,e,[]):vS(t,n,i,e)}function xS(n,e,t){let i,r=sc(()=>{i._dirtyCounter();let s=rR(i,n);if(e&&s===void 0)throw new Ce(-951,!1);return s});return i=r[_n],i._dirtyCounter=Rn(0),i._flatValue=void 0,r}function SS(n){return xS(!0,!1,n)}function MS(n){return xS(!0,!0,n)}function iR(n,e){let t=n[_n];t._lView=Mt(),t._queryIndex=e,t._queryList=_S(t._lView,e),t._queryList.onDirty(()=>t._dirtyCounter.update(i=>i+1))}function rR(n,e){let t=n._lView,i=n._queryIndex;if(t===void 0||i===void 0||t[je]&4)return e?void 0:dr;let r=_S(t,i),s=nR(t,i);return r.reset(s,FD),e?r.first:r._changesDetected||n._flatValue===void 0?n._flatValue=r.toArray():n._flatValue}function $o(n){return!!n&&typeof n.then=="function"}function Vg(n){return!!n&&typeof n.subscribe=="function"}var Gs=class{},Ud=class{};var Dd=class extends Gs{ngModuleType;_parent;_bootstrapComponents=[];_r3Injector;instance;destroyCbs=[];constructor(e,t,i,r=!0){super(),this.ngModuleType=e,this._parent=t;let s=I_(e);this._bootstrapComponents=KD(s.bootstrap),this._r3Injector=Um(e,t,[{provide:Gs,useValue:this},...i],pc(e),new Set(["environment"])),r&&this.resolveInjectorInitializers()}resolveInjectorInitializers(){this._r3Injector.resolveInjectorInitializers(),this.instance=this._r3Injector.get(this.ngModuleType)}get injector(){return this._r3Injector}destroy(){let e=this._r3Injector;!e.destroyed&&e.destroy(),this.destroyCbs.forEach(t=>t()),this.destroyCbs=null}onDestroy(e){this.destroyCbs.push(e)}},Id=class extends Ud{moduleType;constructor(e){super(),this.moduleType=e}create(e){return new Dd(this.moduleType,e,[])}};var Nc=class extends Gs{injector;instance=null;constructor(e){super();let t=new As([...e.providers,{provide:Gs,useValue:this}],e.parent||vc(),e.debugName,new Set(["environment"]));this.injector=t,e.runEnvironmentInitializers&&t.resolveInjectorInitializers()}destroy(){this.injector.destroy()}onDestroy(e){this.injector.onDestroy(e)}};function kc(n,e,t=null){return new Nc({providers:n,parent:e,debugName:t,runEnvironmentInitializers:!0}).injector}var sR=(()=>{class n{_injector;cachedInjectors=new Map;constructor(t){this._injector=t}getOrCreateStandaloneInjector(t){if(!t.standalone)return null;if(!this.cachedInjectors.has(t)){let i=ym(!1,t.type),r=i.length>0?kc([i],this._injector,""):null;this.cachedInjectors.set(t,r)}return this.cachedInjectors.get(t)}ngOnDestroy(){try{for(let t of this.cachedInjectors.values())t!==null&&t.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=ct({token:n,providedIn:"environment",factory:()=>new n(Ze(fn))})}return n})();function yr(n){return Eg(()=>{let e=bS(n),t=at(he({},e),{decls:n.decls,vars:n.vars,template:n.template,consts:n.consts||null,ngContentSelectors:n.ngContentSelectors,onPush:n.changeDetection!==Sg.Eager,directiveDefs:null,pipeDefs:null,dependencies:e.standalone&&n.dependencies||null,getStandaloneInjector:e.standalone?r=>r.get(sR).getOrCreateStandaloneInjector(t):null,getExternalStyles:null,data:n.data||{},encapsulation:n.encapsulation||Ii.Emulated,styles:n.styles||dr,_:null,schemas:n.schemas||null,tView:null,id:""});e.standalone&&$s("NgStandalone"),wS(t);let i=n.dependencies;return t.directiveDefs=KE(i,oR),t.pipeDefs=KE(i,A_),t.id=lR(t),t})}function oR(n){return Ps(n)||Uu(n)}function aR(n,e){if(n==null)return Ls;let t={};for(let i in n)if(Object.hasOwn(n,i)){let r=n[i],s,o,a,c;Array.isArray(r)?(a=r[0],s=r[1],o=r[2]??s,c=r[3]||null):(s=r,o=r,a=Ld.None,c=null),t[s]=[i,a,c],e[s]=o}return t}function cR(n){if(n==null)return Ls;let e={};for(let t in n)Object.hasOwn(n,t)&&(e[n[t]]=t);return e}function Bd(n){return Eg(()=>{let e=bS(n);return wS(e),e})}function zg(n){return{type:n.type,name:n.name,factory:null,pure:n.pure!==!1,standalone:n.standalone??!0,onDestroy:n.type.prototype.ngOnDestroy||null}}function bS(n){let e={};return{type:n.type,providersResolver:null,viewProvidersResolver:null,factory:null,hostBindings:n.hostBindings||null,hostVars:n.hostVars||0,hostAttrs:n.hostAttrs||null,contentQueries:n.contentQueries||null,declaredInputs:e,inputConfig:n.inputs||Ls,exportAs:n.exportAs||null,standalone:n.standalone??!0,selectors:n.selectors||dr,viewQuery:n.viewQuery||null,features:n.features||null,setInput:null,resolveHostDirectives:null,hostDirectives:null,controlDef:null,signalFormsInputPresence:null,inputs:aR(n.inputs,e),outputs:cR(n.outputs),debugInfo:null}}function wS(n){n.features?.forEach(e=>e(n))}function KE(n,e){return n?()=>{let t=typeof n=="function"?n():n,i=[];for(let r of t){let s=e(r);s!==null&&i.push(s)}return i}:null}function lR(n){let e=0,t=typeof n.consts=="function"?"":n.consts,i=[n.selectors,n.ngContentSelectors,n.hostVars,n.hostAttrs,t,n.vars,n.decls,n.encapsulation,n.standalone,n.exportAs,JSON.stringify(n.inputs),JSON.stringify(n.outputs),Object.getOwnPropertyNames(n.type.prototype),!!n.contentQueries,!!n.viewQuery];for(let s of i.join("|"))e=Math.imul(31,e)+s.charCodeAt(0)<<0;return e+=2147483648,"c"+e}var TS=new Fe("");var Gg=(()=>{class n{resolve;reject;initialized=!1;done=!1;donePromise=new Promise((t,i)=>{this.resolve=t,this.reject=i});appInits=ae(TS,{optional:!0})??[];injector=ae(Kn);destroyRef=ae(li);constructor(){}runInitializers(){if(this.initialized)return;let t=[];for(let r of this.appInits){if(this.destroyRef.destroyed)break;let s=hn(this.injector,r);if($o(s))t.push(s);else if(Vg(s)){let o=new Promise((a,c)=>{let l=!1,u,d=()=>{l=!0,u?.(),u=void 0},f=s.subscribe({complete:()=>{d(),a()},error:h=>{d(),c(h)}});l||(this.destroyRef.destroyed?(f?.unsubscribe?.(),d(),a()):u=this.destroyRef.onDestroy(()=>{f?.unsubscribe?.(),d(),a()}))});t.push(o)}}let i=()=>{this.done=!0,this.resolve()};if(this.destroyRef.destroyed)t.length>0&&Promise.all(t).catch(()=>{}),this.resolve();else if(t.length===0)i();else{let r=this.destroyRef.onDestroy(()=>{this.resolve()});Promise.all(t).then(()=>{r(),this.destroyRef.destroyed||i()}).catch(s=>{r(),this.destroyRef.destroyed||this.reject(s)})}this.initialized=!0}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();function uR(n,e,t,i,r,s,o,a){if(t.firstCreatePass){n.mergedAttrs=Pd(n.mergedAttrs,n.attrs);let u=n.tView=Pg(2,n,r,s,o,t.directiveRegistry,t.pipeRegistry,null,t.schemas,t.consts,null);t.queries!==null&&(t.queries.template(t,n),u.queries=t.queries.embeddedTView(n))}a&&(n.flags|=a),Fo(n,!1);let c=dR(t,e,n,i);rd()&&Rg(t,e,c,n),Ho(c,e);let l=sS(c,e,c,n);e[i+nn]=l,Lg(e,l),$A(l,n,e)}function CS(n,e,t,i,r,s,o,a,c,l,u){let d=t+nn,f;if(e.firstCreatePass){if(f=Fd(e,d,4,o||null,a||null),l!=null){let h=Vr(e.consts,l);f.localNames=[];for(let g=0;g<h.length;g+=2)f.localNames.push(h[g],-1)}}else f=e.data[d];return uR(f,n,e,t,i,r,s,c),l!=null&&Fg(n,f,u),f}var dR=fR;function fR(n,e,t,i){return sd(!0),e[qt].createComment("")}var jg=(()=>{class n{log(t){console.log(t)}warn(t){console.warn(t)}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"platform"})}return n})();var Wg=new Fe("");var Hd=new Fe("");function DS(){Ip(n=>{let e="";throw new Ce(-600,e)})}var hR=10;var qo=(()=>{class n{_runningTick=!1;_destroyed=!1;_destroyListeners=[];_views=[];internalErrorHandler=ae(Ci);afterRenderManager=ae(Fx);zonelessEnabled=ae(wc);rootEffectScheduler=ae(ld);dirtyFlags=0;tracingSnapshot=null;allTestViews=new Set;autoDetectTestViews=new Set;includeAllTestViews=!1;afterTick=new zt;get allViews(){return[...(this.includeAllTestViews?this.allTestViews:this.autoDetectTestViews).keys(),...this._views]}get destroyed(){return this._destroyed}componentTypes=[];components=[];internalPendingTask=ae(Gr);get isStable(){return this.internalPendingTask.hasPendingTasksObservable.pipe(kt(t=>!t))}constructor(){ae(jo,{optional:!0})}whenStable(){let t;return new Promise(i=>{t=this.isStable.subscribe({next:r=>{r&&i()}})}).finally(()=>{t.unsubscribe()})}_injector=ae(fn);_rendererFactory=null;get injector(){return this._injector}bootstrap(t,i){return this.bootstrapImpl(t,i)}bootstrapImpl(t,i,r=Kn.NULL){return this._injector.get(jt).run(()=>{if(bt(mt.BootstrapComponentStart),!this._injector.get(Gg).done){let m="";throw new Ce(405,m)}let a=Ps(t),c=this._injector.get(Gs),l=new Rc(a,c);this.componentTypes.push(t);let{hostElement:u,directives:d,bindings:f}=pR(i),h=u||l.selector,g=l.create(r,[],h,c.injector,d,f),E=g.location.nativeElement,p=g.injector.get(Wg,null);return p?.registerApplication(E),g.onDestroy(()=>{this.detachView(g.hostView),Dc(this.components,g),p?.unregisterApplication(E)}),this._loadComponent(g),bt(mt.BootstrapComponentEnd,g),g})}tick(){this.zonelessEnabled||(this.dirtyFlags|=1),this._tick()}_tick(){bt(mt.ChangeDetectionStart),this.tracingSnapshot!==null?this.tracingSnapshot.run(Dg.CHANGE_DETECTION,this.tickImpl):this.tickImpl()}tickImpl=()=>{if(this._runningTick)throw bt(mt.ChangeDetectionEnd),new Ce(101,!1);let t=Le(null);try{this._runningTick=!0,this.synchronize()}finally{this._runningTick=!1,this.tracingSnapshot?.dispose(),this.tracingSnapshot=null,Le(t),this.afterTick.next(),bt(mt.ChangeDetectionEnd)}};synchronize(){this._rendererFactory===null&&!this._injector.destroyed&&(this._rendererFactory=this._injector.get(zs,null,{optional:!0}));let t=0;for(;this.dirtyFlags!==0&&t++<hR;){bt(mt.ChangeDetectionSyncStart);try{this.synchronizeOnce()}finally{bt(mt.ChangeDetectionSyncEnd)}}}synchronizeOnce(){this.dirtyFlags&16&&(this.dirtyFlags&=-17,this.rootEffectScheduler.flush());let t=!1;if(this.dirtyFlags&7){let i=!!(this.dirtyFlags&1);this.dirtyFlags&=-8,this.dirtyFlags|=8;for(let{_lView:r}of this.allViews){if(!i&&!Sc(r))continue;let s=i&&!this.zonelessEnabled?0:1;eS(r,s),t=!0}if(this.dirtyFlags&=-5,this.syncDirtyFlagsWithViews(),this.dirtyFlags&23)return}t||(this._rendererFactory?.begin?.(),this._rendererFactory?.end?.()),this.dirtyFlags&8&&(this.dirtyFlags&=-9,this.afterRenderManager.execute()),this.syncDirtyFlagsWithViews()}syncDirtyFlagsWithViews(){if(this.allViews.some(({_lView:t})=>Sc(t))){this.dirtyFlags|=2;return}else this.dirtyFlags&=-8}attachView(t){let i=t;this._views.push(i),i.attachToAppRef(this)}detachView(t){let i=t;Dc(this._views,i),i.detachFromAppRef()}_loadComponent(t){this.attachView(t.hostView);try{this.tick()}catch(r){this.internalErrorHandler(r)}this.components.push(t),this._injector.get(Hd,[]).forEach(r=>r(t))}ngOnDestroy(){if(!this._destroyed)try{this._destroyListeners.forEach(t=>t()),this._views.slice().forEach(t=>t.destroy())}finally{this._destroyed=!0,this._views=[],this._destroyListeners=[],this.tracingSnapshot?.dispose(),this.tracingSnapshot=null}}onDestroy(t){return this._destroyListeners.push(t),()=>Dc(this._destroyListeners,t)}destroy(){if(this._destroyed)throw new Ce(406,!1);let t=this._injector;t.destroy&&!t.destroyed&&t.destroy()}get viewCount(){return this._views.length}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();function pR(n){return n===void 0||typeof n=="string"||n instanceof Element?{hostElement:n}:n}function Dc(n,e){let t=n.indexOf(e);t>-1&&n.splice(t,1)}function Xo(n,e,t,i,r,s,o,a){$s("NgControlFlow");let c=Mt(),l=Ti(),u=Vr(l.consts,s);return CS(c,l,n,e,t,i,r,u,256,o,a),$g}function $g(n,e,t,i,r,s,o,a){return $s("NgControlFlow"),mR(n,e,t,i,r,s,o,a),$g}function mR(n,e,t,i,r,s,o,a){let c=Mt(),l=Ti(),u=Vr(l.consts,s);CS(c,l,n,e,t,i,r,u,512,o,a)}function Yo(n,e){$s("NgControlFlow");let t=Mt(),i=Qu(),r=t[i]!==Yi?t[i]:-1,s=r!==-1?JE(t,nn+r):void 0,o=0;if(Oc(t,i,n)){let a=Le(null);try{if(s!==void 0&&tA(s,o),n!==-1){let c=nn+n,l=JE(t,c),u=gR(t[Be],c),d=lA(l,u,t),f=Xx(t,u,e,{dehydratedView:d});oS(l,f,o,og(u,d))}}finally{Le(a)}}else if(s!==void 0){let a=eA(s,o);a!==void 0&&(a[tn]=e)}}function JE(n,e){return n[e]}function gR(n,e){return qu(n,e)}function QE(n,e,t,i,r){qx(e,n,t,r?"class":"style",i)}function Ad(n,e,t,i){let r=Mt(),s=r[Be],o=n+nn,a=s.firstCreatePass?fS(o,r,2,e,FI,eE(),t,i):s.data[o];if(Hr(a)){let c=r[ji].tracingService;if(c&&c.componentCreate){let l=s.data[a.directiveStart+a.componentOffset];return c.componentCreate(uS(l),()=>(ex(n,e,r,a,i),Ad))}}return ex(n,e,r,a,i),Ad}function ex(n,e,t,i,r){if(Wx(i,t,n,e,IS),Wu(i)){let s=t[Be];II(s,t,i),Ax(s,i,t)}r!=null&&Fg(t,i)}function qg(){let n=Ti(),e=fi(),t=$x(e);return n.firstCreatePass&&hS(n,t),Am(t)&&Rm(),Im(),t.classesWithoutHost!=null&&xD(t)&&QE(n,t,Mt(),t.classesWithoutHost,!0),t.stylesWithoutHost!=null&&SD(t)&&QE(n,t,Mt(),t.stylesWithoutHost,!1),qg}function Zo(n,e,t,i){return Ad(n,e,t,i),qg(),Zo}function Nn(n,e,t,i){let r=Mt(),s=r[Be],o=n+nn,a=s.firstCreatePass?TA(o,s,2,e,t,i):s.data[o];return Wx(a,r,n,e,IS),i!=null&&Fg(r,a),Nn}function jn(){let n=fi(),e=$x(n);return Am(e)&&Rm(),Im(),jn}function Ys(n,e,t,i){return Nn(n,e,t,i),jn(),Ys}var IS=(n,e,t,i,r)=>(sd(!0),Rx(e[qt],i,km()));function Xg(){return Mt()}function Vd(n,e,t){let i=Mt(),r=Qu();if(Oc(i,r,e)){let s=Ti(),o=gE();PI(o,i,n,e,i[qt],t)}return Vd}function Ko(n,e,t){let i=Mt(),r=Ti(),s=fi();return(s.type&3||t)&&fA(s,r,i,t,i[qt],n,e,dA(s,i,e)),Ko}function Jo(n=1){return mE(n)}function zd(n,e,t,i){return iR(n,QA(e,t,i)),zd}function Yg(n=1){td(dE()+n)}function dd(n,e){return n<<17|e<<2}function js(n){return n>>17&32767}function yR(n){return(n&2)==2}function vR(n,e){return n&131071|e<<17}function gg(n){return n|2}function zo(n){return(n&131068)>>2}function Xm(n,e){return n&-131069|e<<2}function _R(n){return(n&1)===1}function yg(n){return n|1}function ER(n,e,t,i,r,s){let o=s?e.classBindings:e.styleBindings,a=js(o),c=zo(o);n[i]=t;let l=!1,u;if(Array.isArray(t)){let d=t;u=d[1],(u===null||Io(d,u)>0)&&(l=!0)}else u=t;if(r)if(c!==0){let f=js(n[a+1]);n[i+1]=dd(f,a),f!==0&&(n[f+1]=Xm(n[f+1],i)),n[a+1]=vR(n[a+1],i)}else n[i+1]=dd(a,0),a!==0&&(n[a+1]=Xm(n[a+1],i)),a=i;else n[i+1]=dd(c,0),a===0?a=i:n[c+1]=Xm(n[c+1],i),c=i;l&&(n[i+1]=gg(n[i+1])),tx(n,u,i,!0),tx(n,u,i,!1),xR(e,u,n,i,s),o=dd(a,c),s?e.classBindings=o:e.styleBindings=o}function xR(n,e,t,i,r){let s=r?n.residualClasses:n.residualStyles;s!=null&&typeof e=="string"&&Io(s,e)>=0&&(t[i+1]=yg(t[i+1]))}function tx(n,e,t,i){let r=n[t+1],s=e===null,o=i?js(r):zo(r),a=!1;for(;o!==0&&(a===!1||s);){let c=n[o],l=n[o+1];SR(c,e)&&(a=!0,n[o+1]=i?yg(l):gg(l)),o=i?js(l):zo(l)}a&&(n[t+1]=i?gg(r):yg(r))}function SR(n,e){return n===null||e==null||(Array.isArray(n)?n[1]:n)===e?!0:Array.isArray(n)&&typeof e=="string"?Io(n,e)>=0:!1}function Gd(n,e){return MR(n,e,null,!0),Gd}function MR(n,e,t,i){let r=Mt(),s=Ti(),o=oE(2);if(s.firstUpdatePass&&wR(s,n,o,i),e!==Yi&&Oc(r,o,e)){let a=s.data[Hs()];AR(s,a,r,r[qt],n,r[o+1]=RR(e,t),i,o)}}function bR(n,e){return e>=n.expandoStartIndex}function wR(n,e,t,i){let r=n.data;if(r[t+1]===null){let s=r[Hs()],o=bR(n,t);NR(s,i)&&e===null&&!o&&(e=!1),e=TR(r,s,e,i),ER(r,s,e,t,o,i)}}function TR(n,e,t,i){let r=uE(n),s=i?e.residualClasses:e.residualStyles;if(r===null)(i?e.classBindings:e.styleBindings)===0&&(t=Ym(null,n,e,t,i),t=Pc(t,e.attrs,i),s=null);else{let o=e.directiveStylingLast;if(o===-1||n[o]!==r)if(t=Ym(r,n,e,t,i),s===null){let c=CR(n,e,i);c!==void 0&&Array.isArray(c)&&(c=Ym(null,n,e,c[1],i),c=Pc(c,e.attrs,i),DR(n,e,i,c))}else s=IR(n,e,i)}return s!==void 0&&(i?e.residualClasses=s:e.residualStyles=s),t}function CR(n,e,t){let i=t?e.classBindings:e.styleBindings;if(zo(i)!==0)return n[js(i)]}function DR(n,e,t,i){let r=t?e.classBindings:e.styleBindings;n[js(r)]=i}function IR(n,e,t){let i,r=e.directiveEnd;for(let s=1+e.directiveStylingLast;s<r;s++){let o=n[s].hostAttrs;i=Pc(i,o,t)}return Pc(i,e.attrs,t)}function Ym(n,e,t,i,r){let s=null,o=t.directiveEnd,a=t.directiveStylingLast;for(a===-1?a=t.directiveStart:a++;a<o&&(s=e[a],i=Pc(i,s.hostAttrs,r),s!==n);)a++;return n!==null&&(t.directiveStylingLast=a),i}function Pc(n,e,t){let i=t?1:2,r=-1;if(e!==null)for(let s=0;s<e.length;s++){let o=e[s];typeof o=="number"?r=o:r===i&&(Array.isArray(n)||(n=n===void 0?[]:["",n]),U_(n,o,t?!0:e[++s]))}return n===void 0?null:n}function AR(n,e,t,i,r,s,o,a){if(!(e.type&3))return;let c=n.data,l=c[a+1],u=_R(l)?nx(c,e,t,r,zo(l),o):void 0;if(!Rd(u)){Rd(s)||yR(l)&&(s=nx(c,null,t,r,a,o));let d=Mm(Hs(),t);wI(i,o,d,r,s)}}function nx(n,e,t,i,r,s){let o=e===null,a;for(;r>0;){let c=n[r],l=Array.isArray(c),u=l?c[1]:c,d=u===null,f=t[r+1];f===Yi&&(f=d?dr:void 0);let h=d?zu(f,i):u===i?f:void 0;if(l&&!Rd(h)&&(h=zu(c,i)),Rd(h)&&(a=h,o))return a;let g=n[r+1];r=o?js(g):zo(g)}if(e!==null){let c=s?e.residualClasses:e.residualStyles;c!=null&&(a=zu(c,i))}return a}function Rd(n){return n!==void 0}function RR(n,e){return n==null||n===""||(typeof e=="string"?n=Sd(n)+e:typeof n=="object"&&(n=pc(Sd(n)))),n}function NR(n,e){return(n.flags&(e?8:16))!==0}function Qn(n,e=""){let t=Mt(),i=Ti(),r=n+nn,s=i.firstCreatePass?Fd(i,r,1,e,null):i.data[r],o=PR(i,t,s,e);t[r]=o,rd()&&Rg(i,t,o,s),Fo(s,!1)}var PR=(n,e,t,i)=>(sd(!0),$D(e[qt],i));function OR(n,e,t,i=""){return Oc(n,Qu(),t)?e+R_(t)+i:Yi}function Qo(n){return Wr("",n),Qo}function Wr(n,e,t){let i=Mt(),r=OR(i,n,e,t);return r!==Yi&&LR(i,Hs(),r),Wr}function LR(n,e,t){let i=Mm(e,n);qD(n[qt],i,t)}function FR(n,e){let t=n[e];return t===Yi?void 0:t}function kR(n,e,t,i,r,s){let o=e+t;return Oc(n,o,r)?uA(n,o+1,s?i.call(s,r):i(r)):FR(n,o+1)}function jd(n,e){let t=Ti(),i,r=n+nn;t.firstCreatePass?(i=UR(e,t.pipeRegistry),t.data[r]=i,i.onDestroy&&(t.destroyHooks??=[]).push(r,i.onDestroy)):i=t.data[r];let s=i.factory||(i.factory=Is(i.type,!0)),o,a=Dn(Lc);try{let c=_d(!1),l=s();return _d(c),bm(t,Mt(),r,l),l}finally{Dn(a)}}function UR(n,e){if(e)for(let t=e.length-1;t>=0;t--){let i=e[t];if(n===i.name)return i}}function Wd(n,e,t){let i=n+nn,r=Mt(),s=q_(r,i);return BR(r,i)?kR(r,rE(),e,s.transform,t,s):s.transform(t)}function BR(n,e){return n[Be].data[e].pure}var AS=(()=>{class n{applicationErrorHandler=ae(Ci);appRef=ae(qo);taskService=ae(Gr);ngZone=ae(jt);zonelessEnabled=ae(wc);tracing=ae(jo,{optional:!0});zoneIsDefined=typeof Zone<"u"&&!!Zone.root.run;schedulerTickApplyArgs=[{data:{__scheduler_tick__:!0}}];subscriptions=new ln;innerNgZone=this.zoneIsDefined?this.ngZone._inner??null:null;scheduleInRootZone=!this.zonelessEnabled&&this.zoneIsDefined&&(ae(zm,{optional:!0})??!1);cancelScheduledCallback=null;useMicrotaskScheduler=!1;runningTick=!1;pendingRenderTaskId=null;constructor(){this.subscriptions.add(this.appRef.afterTick.subscribe(()=>{let t=this.taskService.add();if(!this.runningTick&&(this.cleanup(),!this.zonelessEnabled||this.appRef.includeAllTestViews)){this.taskService.remove(t);return}this.switchToMicrotaskScheduler(),this.taskService.remove(t)})),this.subscriptions.add(this.ngZone.onUnstable.subscribe(()=>{this.runningTick||this.cleanup()}))}switchToMicrotaskScheduler(){this.ngZone.runOutsideAngular(()=>{let t=this.taskService.add();this.useMicrotaskScheduler=!0,queueMicrotask(()=>{this.useMicrotaskScheduler=!1,this.taskService.remove(t)})})}notify(t){if(!this.zonelessEnabled&&t===5)return;switch(t){case 0:case 2:{this.appRef.dirtyFlags|=2;break}case 3:case 4:case 5:case 1:{this.appRef.dirtyFlags|=4;break}case 6:{this.appRef.dirtyFlags|=2;break}case 12:{this.appRef.dirtyFlags|=16;break}case 13:{this.appRef.dirtyFlags|=2;break}case 11:break;default:this.appRef.dirtyFlags|=8}if(this.appRef.dirtyFlags!==0&&!this.appRef.destroyed&&(this.appRef.tracingSnapshot=this.tracing?.snapshot(this.appRef.tracingSnapshot)??null),!this.shouldScheduleTick())return;let i=this.useMicrotaskScheduler?EE:Bm;this.pendingRenderTaskId=this.taskService.add(),this.scheduleInRootZone?this.cancelScheduledCallback=Zone.root.run(()=>i(()=>this.tick())):this.cancelScheduledCallback=this.ngZone.runOutsideAngular(()=>i(()=>this.tick()))}shouldScheduleTick(){return!(this.appRef.destroyed||this.pendingRenderTaskId!==null||this.runningTick||this.appRef._runningTick||!this.zonelessEnabled&&this.innerNgZone!==null&&this.isInNgZone())}isInNgZone(){let t=Zone.current;for(;t;){if(t===this.innerNgZone)return!0;t=t.parent}return!1}tick(){if(this.runningTick||this.appRef.destroyed)return;if(this.appRef.dirtyFlags===0){this.appRef.tracingSnapshot?.dispose(),this.appRef.tracingSnapshot=null,this.cleanup();return}!this.zonelessEnabled&&this.appRef.dirtyFlags&7&&(this.appRef.dirtyFlags|=1);let t=this.taskService.add();try{this.ngZone.run(()=>{this.runningTick=!0,this.appRef._tick()},void 0,this.schedulerTickApplyArgs)}catch(i){this.applicationErrorHandler(i)}finally{this.taskService.remove(t),this.cleanup()}}ngOnDestroy(){this.subscriptions.unsubscribe(),this.cleanup()}cleanup(){if(this.runningTick=!1,this.cancelScheduledCallback?.(),this.cancelScheduledCallback=null,this.pendingRenderTaskId!==null){let t=this.pendingRenderTaskId;this.pendingRenderTaskId=null,this.taskService.remove(t)}}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();function Zg(){return $s("NgZoneless"),Fr([...Kg(),[]])}function Kg(){return[{provide:Rs,useExisting:AS},{provide:jt,useClass:hc},{provide:wc,useValue:!0}]}var Jg=(()=>{class n{compileModuleSync(t){return new Id(t)}compileModuleAsync(t){return Promise.resolve(this.compileModuleSync(t))}clearCache(){}clearCacheFor(t){}getModuleId(t){}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();function Uc(n,e){return sc(n,e?.equal)}function vr(n){return q0(n)}function FS(n,e){let t=Object.create(ox);t.value=n,t.transformFn=e?.transform;function i(){if(_s(t),t.value===_g){let r=null;throw new Ce(-950,r)}return t.value}return i[_n]=t,i}function ty(n){return o1(n)?n.default:n}function o1(n){return n&&typeof n=="object"&&"default"in n}function RS(n,e){return FS(n,e)}function a1(n){return FS(_g,n)}var ny=(RS.required=a1,RS);function NS(n,e){return SS(e)}function c1(n,e){return MS(e)}var kS=(NS.required=c1,NS);var l1=1e4;var Gq=l1-1e3;var Xd=(()=>{class n{static __NG_ELEMENT_ID__=u1}return n})();function u1(n){return d1(fi(),Mt(),(n&16)===16)}function d1(n,e,t){if(Hr(n)&&!t){let i=$i(n.index,e);return new jr(i,i)}else if(n.type&175){let i=e[zn];return new jr(i,e)}return null}var Qg=new Fe(""),f1=new Fe("");function $d(n){return!n.moduleRef}function h1(n){let e=$d(n)?n.r3Injector:n.moduleRef.injector,t=e.get(jt);return t.run(()=>{$d(n)?n.r3Injector.resolveInjectorInitializers():n.moduleRef.resolveInjectorInitializers();let i=e.get(Ci),r;if(t.runOutsideAngular(()=>{r=t.onError.subscribe({next:i})}),$d(n)){let o=()=>e.destroy(),a=n.platformInjector.get(Qg);a.add(o),e.onDestroy(()=>{r.unsubscribe(),a.delete(o)})}else{let o=()=>n.moduleRef.destroy(),a=n.platformInjector.get(Qg);a.add(o),n.moduleRef.onDestroy(()=>{Dc(n.allPlatformModules,n.moduleRef),r.unsubscribe(),a.delete(o)})}let s=(o,a)=>{if(!e.destroyed){if(!e.get(f1,!0)){a?.();return}o()}};return m1(i,t,e,()=>{let o=e.get(Gr),a=o.add(),c=e.get(Gg);if($d(n)){let l=e.get(qo);return c.runInitializers(),c.donePromise.then(()=>(s(()=>{n.rootComponent!==void 0&&l.bootstrap(n.rootComponent)}),l)).finally(()=>{o.remove(a)})}return c.runInitializers(),c.donePromise.then(()=>(s(()=>p1?.(n.moduleRef,n.allPlatformModules),()=>n.allPlatformModules.push(n.moduleRef)),n.moduleRef)).finally(()=>{o.remove(a)})})})}var p1;function m1(n,e,t,i){try{let r=i();return $o(r)?r.catch(s=>{throw t.destroyed||e.runOutsideAngular(()=>n(s)),s}):r}catch(r){throw t.destroyed||e.runOutsideAngular(()=>n(r)),r}}var qd=null;function g1(n=[],e){return Kn.create({name:e,providers:[{provide:yc,useValue:"platform"},{provide:Qg,useValue:new Set([()=>qd=null])},...n]})}function y1(n=[]){if(qd)return qd;let e=g1(n);return qd=e,DS(),v1(e),e}function v1(n){let e=n.get(od,null);hn(n,()=>{e?.forEach(t=>t())})}function US(n){let{rootComponent:e,appProviders:t,platformProviders:i,platformRef:r}=n;bt(mt.BootstrapApplicationStart);try{let s=r?.injector??y1(i),o=[Kg(),bE,...t||[]],a=new Nc({providers:o,parent:s,debugName:"",runEnvironmentInitializers:!1});if(r?.destroyed){let c=a.injector.get(qo);return a.injector.destroy(),Promise.resolve(c)}return h1({r3Injector:a.injector,platformInjector:s,rootComponent:e})}catch(s){return Promise.reject(s)}finally{bt(mt.BootstrapApplicationEnd)}}var BS=null;function _r(){return BS}function iy(n){BS??=n}var Bc=class{},Yd=(()=>{class n{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:()=>ae(HS),providedIn:"platform"})}return n})();var HS=(()=>{class n extends Yd{_location;_history;_doc=ae(Wt);constructor(){super(),this._location=window.location,this._history=window.history}getBaseHrefFromDOM(){return _r().getBaseHref(this._doc)}onPopState(t){let i=_r().getGlobalEventTarget(this._doc,"window");return i.addEventListener("popstate",t,!1),()=>i.removeEventListener("popstate",t)}onHashChange(t){let i=_r().getGlobalEventTarget(this._doc,"window");return i.addEventListener("hashchange",t,!1),()=>i.removeEventListener("hashchange",t)}get href(){return this._location.href}get protocol(){return this._location.protocol}get hostname(){return this._location.hostname}get port(){return this._location.port}get pathname(){return this._location.pathname}get search(){return this._location.search}get hash(){return this._location.hash}set pathname(t){this._location.pathname=t}pushState(t,i,r){this._history.pushState(t,i,r)}replaceState(t,i,r){(r===""?this.href:new URL(r,this._doc.baseURI).href)===this.href?this._history.replaceState(t,i):this._history.replaceState(t,i,r)}forward(){this._history.forward()}back(){this._history.back()}historyGo(t=0){this._history.go(t)}getState(){return this._history.state}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:()=>new n,providedIn:"platform"})}return n})();function GS(n,e){return n?e?n.endsWith("/")?e.startsWith("/")?n+e.slice(1):n+e:e.startsWith("/")?n+e:`${n}/${e}`:n:e}function VS(n){let e=n.search(/#|\?|$/);return n[e-1]==="/"?n.slice(0,e-1)+n.slice(e):n}function $r(n){return n&&n[0]!=="?"?`?${n}`:n}var Zd=(()=>{class n{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:()=>ae(E1),providedIn:"root"})}return n})(),_1=new Fe(""),E1=(()=>{class n extends Zd{_platformLocation;_baseHref;_removeListenerFns=[];constructor(t,i){super(),this._platformLocation=t,this._baseHref=i??this._platformLocation.getBaseHrefFromDOM()??ae(Wt).location?.origin??""}ngOnDestroy(){for(;this._removeListenerFns.length;)this._removeListenerFns.pop()()}onPopState(t){this._removeListenerFns.push(this._platformLocation.onPopState(t),this._platformLocation.onHashChange(t))}getBaseHref(){return this._baseHref}prepareExternalUrl(t){return GS(this._baseHref,t)}path(t=!1){let i=this._platformLocation.pathname+$r(this._platformLocation.search),r=this._platformLocation.hash;return r&&t?`${i}${r}`:i}pushState(t,i,r,s){let o=this.prepareExternalUrl(r+$r(s));this._platformLocation.pushState(t,i,o)}replaceState(t,i,r,s){let o=this.prepareExternalUrl(r+$r(s));this._platformLocation.replaceState(t,i,o)}forward(){this._platformLocation.forward()}back(){this._platformLocation.back()}getState(){return this._platformLocation.getState()}historyGo(t=0){this._platformLocation.historyGo?.(t)}static \u0275fac=function(i){return new(i||n)(Ze(Yd),Ze(_1,8))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();var ea=(()=>{class n{_subject=new zt;_basePath;_locationStrategy;_urlChangeListeners=[];_urlChangeSubscription=null;constructor(t){this._locationStrategy=t;let i=this._locationStrategy.getBaseHref();this._basePath=M1(VS(zS(i))),this._locationStrategy.onPopState(r=>{let s={url:this.path(!0),pop:!0,state:r.state,type:r.type};r.hasUAVisualTransition&&(s.hasUAVisualTransition=!0),this._subject.next(s)})}ngOnDestroy(){this._urlChangeSubscription?.unsubscribe(),this._urlChangeListeners=[]}path(t=!1){return this.normalize(this._locationStrategy.path(t))}getState(){return this._locationStrategy.getState()}isCurrentPathEqualTo(t,i=""){return this.path()==this.normalize(t+$r(i))}normalize(t){return n.stripTrailingSlash(S1(this._basePath,zS(t)))}prepareExternalUrl(t){return t&&t[0]!=="/"&&(t="/"+t),this._locationStrategy.prepareExternalUrl(t)}go(t,i="",r=null){this._locationStrategy.pushState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+$r(i)),r)}replaceState(t,i="",r=null){this._locationStrategy.replaceState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+$r(i)),r)}forward(){this._locationStrategy.forward()}back(){this._locationStrategy.back()}historyGo(t=0){this._locationStrategy.historyGo?.(t)}onUrlChange(t){return this._urlChangeListeners.push(t),this._urlChangeSubscription??=this.subscribe(i=>{this._notifyUrlChangeListeners(i.url,i.state)}),()=>{let i=this._urlChangeListeners.indexOf(t);i>-1&&this._urlChangeListeners.splice(i,1),this._urlChangeListeners.length===0&&(this._urlChangeSubscription?.unsubscribe(),this._urlChangeSubscription=null)}}_notifyUrlChangeListeners(t="",i){this._urlChangeListeners.forEach(r=>r(t,i))}subscribe(t,i,r){return this._subject.subscribe({next:t,error:i??void 0,complete:r??void 0})}static normalizeQueryParams=$r;static joinWithSlash=GS;static stripTrailingSlash=VS;static \u0275fac=function(i){return new(i||n)(Ze(Zd))};static \u0275prov=ct({token:n,factory:()=>x1(),providedIn:"root"})}return n})();function x1(){return new ea(Ze(Zd))}function S1(n,e){if(!n||!e.startsWith(n))return e;let t=e.substring(n.length);return t===""||["/",";","?","#"].includes(t[0])?t:e}function zS(n){return n.replace(/\/index\.html$/,"")}function M1(n){if(new RegExp("^(https?:)?//").test(n)){let[,t]=n.split(/\/\/[^\/]+/);return t}return n}var oy=(function(n){return n[n.Decimal=0]="Decimal",n[n.Percent=1]="Percent",n[n.Currency=2]="Currency",n[n.Scientific=3]="Scientific",n})(oy||{});var Ai={Decimal:0,Group:1,List:2,PercentSign:3,PlusSign:4,MinusSign:5,Exponential:6,SuperscriptingExponent:7,PerMille:8,Infinity:9,NaN:10,TimeSeparator:11,CurrencyDecimal:12,CurrencyGroup:13};function ta(n,e){let t=kd(n),i=t[Wo.NumberSymbols][e];if(typeof i>"u"){if(e===Ai.CurrencyDecimal)return t[Wo.NumberSymbols][Ai.Decimal];if(e===Ai.CurrencyGroup)return t[Wo.NumberSymbols][Ai.Group]}return i}function WS(n,e){return kd(n)[Wo.NumberFormats][e]}var b1=/^(\d+)?\.((\d+)(-(\d+))?)?$/,jS=22,Kd=".",Hc="0",w1=";",T1=",",ry="#";function C1(n,e,t,i,r,s,o=!1){let a="",c=!1;if(!isFinite(n))a=ta(t,Number.isNaN(n)?Ai.NaN:Ai.Infinity);else{let l=A1(n);o&&(l=I1(l));let u=e.minInt,d=e.minFrac,f=e.maxFrac;if(s){let x=s.match(b1);if(x===null)throw new Ce(2306,!1);let I=x[1],M=x[3],D=x[5];I!=null&&(u=sy(I)),M!=null&&(d=sy(M)),D!=null?f=sy(D):M!=null&&d>f&&(f=d);let T=100;if(u>T||d>T||f>T)throw new Ce(2306,!1)}R1(l,d,f);let h=l.digits,g=l.integerLen,E=l.exponent,p=[];for(c=h.every(x=>!x);g<u;g++)h.unshift(0);for(;g<0;g++)h.unshift(0);g>0?p=h.splice(g,h.length):(p=h,h=[0]);let m=[];for(h.length>=e.lgSize&&m.unshift(h.splice(-e.lgSize,h.length).join(""));h.length>e.gSize;)m.unshift(h.splice(-e.gSize,h.length).join(""));h.length&&m.unshift(h.join("")),a=m.join(ta(t,i)),p.length&&(a+=ta(t,r)+p.join("")),E&&(a+=ta(t,Ai.Exponential)+"+"+E)}return n<0&&!c?a=e.negPre+a+e.negSuf:a=e.posPre+a+e.posSuf,a}function $S(n,e,t){let i=WS(e,oy.Decimal),r=D1(i,ta(e,Ai.MinusSign));return C1(n,r,e,Ai.Group,Ai.Decimal,t)}function D1(n,e="-"){let t={minInt:1,minFrac:0,maxFrac:0,posPre:"",posSuf:"",negPre:"",negSuf:"",gSize:0,lgSize:0},i=n.split(w1),r=i[0],s=i[1],o=r.indexOf(Kd)!==-1?r.split(Kd):[r.substring(0,r.lastIndexOf(Hc)+1),r.substring(r.lastIndexOf(Hc)+1)],a=o[0],c=o[1]||"";t.posPre=a.substring(0,a.indexOf(ry));for(let u=0;u<c.length;u++){let d=c.charAt(u);d===Hc?t.minFrac=t.maxFrac=u+1:d===ry?t.maxFrac=u+1:t.posSuf+=d}let l=a.split(T1);if(t.gSize=l[1]?l[1].length:0,t.lgSize=l[2]||l[1]?(l[2]||l[1]).length:0,s){let u=r.length-t.posPre.length-t.posSuf.length,d=s.indexOf(ry);t.negPre=s.substring(0,d).replace(/'/g,""),t.negSuf=s.slice(d+u).replace(/'/g,"")}else t.negPre=e+t.posPre,t.negSuf=t.posSuf;return t}function I1(n){if(n.digits[0]===0)return n;let e=n.digits.length-n.integerLen;return n.exponent?n.exponent+=2:(e===0?n.digits.push(0,0):e===1&&n.digits.push(0),n.integerLen+=2),n}function A1(n){let e=Math.abs(n)+"",t=0,i,r,s,o,a;for((r=e.indexOf(Kd))>-1&&(e=e.replace(Kd,"")),(s=e.search(/e/i))>0?(r<0&&(r=s),r+=+e.slice(s+1),e=e.substring(0,s)):r<0&&(r=e.length),s=0;e.charAt(s)===Hc;s++);if(s===(a=e.length))i=[0],r=1;else{for(a--;e.charAt(a)===Hc;)a--;for(r-=s,i=[],o=0;s<=a;s++,o++)i[o]=Number(e.charAt(s))}return r>jS&&(i=i.splice(0,jS-1),t=r-1,r=1),{digits:i,exponent:t,integerLen:r}}function R1(n,e,t){if(e>t)throw new Ce(2307,!1);let i=n.digits,r=i.length-n.integerLen,s=Math.min(Math.max(e,r),t),o=s+n.integerLen,a=i[o];if(o>0){i.splice(Math.max(n.integerLen,o));for(let d=o;d<i.length;d++)i[d]=0}else{r=Math.max(0,r),n.integerLen=1,i.length=Math.max(1,o=s+1),i[0]=0;for(let d=1;d<o;d++)i[d]=0}if(a>=5)if(o-1<0){for(let d=0;d>o;d--)i.unshift(0),n.integerLen++;i.unshift(1),n.integerLen++}else i[o-1]++;for(;r<Math.max(0,s);r++)i.push(0);let c=s!==0,l=e+n.integerLen,u=i.reduceRight(function(d,f,h,g){return f=f+d,g[h]=f<10?f:f-10,c&&(g[h]===0&&h>=l?g.pop():c=!1),f>=10?1:0},0);u&&(i.unshift(u),n.exponent?(i.pop(),n.exponent++):n.integerLen++)}function sy(n){let e=parseInt(n);if(isNaN(e))throw new Ce(2305,!1);return e}function N1(n,e){return new Ce(2100,!1)}var ay=(()=>{class n{_locale;constructor(t){this._locale=t}transform(t,i,r){if(!P1(t))return null;r||=this._locale;try{let s=O1(t);return $S(s,r,i)}catch(s){throw N1(n,s.message)}}static \u0275fac=function(i){return new(i||n)(Lc(Fc,16))};static \u0275pipe=zg({name:"number",type:n,pure:!0})}return n})();function P1(n){return!(n==null||n===""||n!==n)}function O1(n){if(typeof n=="string"&&!isNaN(Number(n)-parseFloat(n)))return Number(n);if(typeof n!="number")throw new Ce(2309,!1);return n}function cy(n,e){e=encodeURIComponent(e);for(let t of n.split(";")){let i=t.indexOf("="),[r,s]=i==-1?[t,""]:[t.slice(0,i),t.slice(i+1)];if(r.trim()!==e)continue;let o=s;try{o=decodeURIComponent(s)}catch{}return o.length>1&&o[0]==='"'&&o[o.length-1]==='"'&&(o=o.slice(1,-1)),o}return null}var qS="browser";var Vc=class{_doc;constructor(e){this._doc=e}manager},Jd=(()=>{class n extends Vc{constructor(t){super(t)}supports(t){return!0}addEventListener(t,i,r,s){return t.addEventListener(i,r,s),()=>this.removeEventListener(t,i,r,s)}removeEventListener(t,i,r,s){return t.removeEventListener(i,r,s)}static \u0275fac=function(i){return new(i||n)(Ze(Wt))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),tf=new Fe(""),fy=(()=>{class n{_zone;_plugins;_eventNameToPlugin=new Map;constructor(t,i){this._zone=i,t.forEach(o=>{o.manager=this});let r=t.filter(o=>!(o instanceof Jd));this._plugins=r.slice().reverse();let s=t.find(o=>o instanceof Jd);s&&this._plugins.push(s)}addEventListener(t,i,r,s){return this._findPluginFor(i).addEventListener(t,i,r,s)}getZone(){return this._zone}_findPluginFor(t){let i=this._eventNameToPlugin.get(t);if(i)return i;if(i=this._plugins.find(s=>s.supports(t)),!i)throw new Ce(-5101,!1);return this._eventNameToPlugin.set(t,i),i}static \u0275fac=function(i){return new(i||n)(Ze(tf),Ze(jt))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),ly="ng-app-id";function XS(n){for(let e of n)e.remove()}function YS(n,e){let t=e.createElement("style");return t.textContent=n,t}function k1(n,e,t,i){let r=n.head?.querySelectorAll(`style[${ly}="${e}"],link[${ly}="${e}"]`);if(!r||r.length===0)return!1;for(let s of r)s.removeAttribute(ly),s instanceof HTMLLinkElement?i.set(s.href.slice(s.href.lastIndexOf("/")+1),{usage:0,elements:[s]}):s.textContent&&t.set(s.textContent,{usage:0,elements:[s]});return!0}function dy(n,e){let t=e.createElement("link");return t.setAttribute("rel","stylesheet"),t.setAttribute("href",n),t}var hy=(()=>{class n{doc;appId;nonce;inline=new Map;external=new Map;hosts=new Set;constructor(t,i,r,s={}){this.doc=t,this.appId=i,this.nonce=r,k1(t,i,this.inline,this.external)&&this.hosts.add(t.head)}addStyles(t,i){for(let r of t)this.addUsage(r,this.inline,YS);i?.forEach(r=>this.addUsage(r,this.external,dy))}removeStyles(t,i){for(let r of t)this.removeUsage(r,this.inline);i?.forEach(r=>this.removeUsage(r,this.external))}addUsage(t,i,r){let s=i.get(t);s?s.usage++:i.set(t,{usage:1,elements:[...this.hosts].map(o=>this.addElement(o,r(t,this.doc)))})}removeUsage(t,i){let r=i.get(t);r&&(r.usage--,r.usage<=0&&(XS(r.elements),i.delete(t)))}ngOnDestroy(){for(let[,{elements:t}]of[...this.inline,...this.external])XS(t);this.hosts.clear()}addHost(t){if(!this.hosts.has(t)){this.hosts.add(t);for(let[i,{elements:r}]of this.inline)r.push(this.addElement(t,YS(i,this.doc)));for(let[i,{elements:r}]of this.external)r.push(this.addElement(t,dy(i,this.doc)))}}removeHost(t){this.hosts.delete(t);for(let i of[...this.inline.values(),...this.external.values()]){let r=[];for(let s of i.elements)s.parentNode===t?s.remove():r.push(s);i.elements=r}}addElement(t,i){return this.nonce&&i.setAttribute("nonce",this.nonce),t.appendChild(i)}static \u0275fac=function(i){return new(i||n)(Ze(Wt),Ze(Mc),Ze(ad,8),Ze(bc))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),uy={svg:"http://www.w3.org/2000/svg",xhtml:"http://www.w3.org/1999/xhtml",xlink:"http://www.w3.org/1999/xlink",xml:"http://www.w3.org/XML/1998/namespace",xmlns:"http://www.w3.org/2000/xmlns/",math:"http://www.w3.org/1998/Math/MathML"},py=/%COMP%/g;var KS="%COMP%",U1=`_nghost-${KS}`,B1=`_ngcontent-${KS}`,H1=!0,V1=new Fe("",{factory:()=>H1}),z1=new Fe("");function G1(n){return B1.replace(py,n)}function j1(n){return U1.replace(py,n)}function JS(n,e){return e.map(t=>t.replace(py,n))}var my=(()=>{class n{eventManager;sharedStylesHost;appId;removeStylesOnCompDestroy;doc;ngZone;nonce;tracingService;rendererByCompId=new Map;defaultRenderer;cssVarNamespace;constructor(t,i,r,s,o,a,c=null,l=null,u=null){this.eventManager=t,this.sharedStylesHost=i,this.appId=r,this.removeStylesOnCompDestroy=s,this.doc=o,this.ngZone=a,this.nonce=c,this.tracingService=l,this.cssVarNamespace=u??"",this.defaultRenderer=new zc(t,o,a,this.tracingService,this.cssVarNamespace)}createRenderer(t,i){if(!t||!i)return this.defaultRenderer;let r=this.getOrCreateRenderer(t,i);return r instanceof ef?r.applyToHost(t):r instanceof Gc&&r.applyStyles(),r}getOrCreateRenderer(t,i){let r=this.rendererByCompId,s=r.get(i.id);if(!s){let o=this.doc,a=this.ngZone,c=this.eventManager,l=this.sharedStylesHost,u=this.removeStylesOnCompDestroy,d=this.tracingService;switch(i.encapsulation){case Ii.Emulated:s=new ef(c,l,i,this.appId,u,o,a,d,this.cssVarNamespace);break;case Ii.ShadowDom:return new Qd(c,t,i,o,a,this.nonce,d,this.cssVarNamespace,l);case Ii.ExperimentalIsolatedShadowDom:return new Qd(c,t,i,o,a,this.nonce,d,this.cssVarNamespace);default:s=new Gc(c,l,i,u,o,a,d,this.cssVarNamespace);break}r.set(i.id,s)}return s}ngOnDestroy(){this.rendererByCompId.clear()}componentReplaced(t){this.rendererByCompId.delete(t)}static \u0275fac=function(i){return new(i||n)(Ze(fy),Ze(qs),Ze(Mc),Ze(V1),Ze(Wt),Ze(jt),Ze(ad),Ze(jo,8),Ze(z1,8))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),zc=class{eventManager;doc;ngZone;tracingService;cssVarNamespace;data=Object.create(null);throwOnSyntheticProps=!0;constructor(e,t,i,r,s=""){this.eventManager=e,this.doc=t,this.ngZone=i,this.tracingService=r,this.cssVarNamespace=s}destroy(){}destroyNode=null;createElement(e,t){return t?this.doc.createElementNS(uy[t]||t,e):this.doc.createElement(e)}createComment(e){return this.doc.createComment(e)}createText(e){return this.doc.createTextNode(e)}appendChild(e,t){(ZS(e)?e.content:e).appendChild(t)}insertBefore(e,t,i){if(e){let r=ZS(e)?e.content:e;try{r.insertBefore(t,i)}catch(s){throw i!=null&&i.parentNode!==r?new Ce(-5106,!1):s}}}removeChild(e,t){t.remove()}selectRootElement(e,t){let i=typeof e=="string"?this.doc.querySelector(e):e;if(!i)throw new Ce(-5104,!1);return t||(i.textContent=""),i}parentNode(e){return e.parentNode}nextSibling(e){return e.nextSibling}setAttribute(e,t,i,r){if(r){t=r+":"+t;let s=uy[r];s?e.setAttributeNS(s,t,i):e.setAttribute(t,i)}else e.setAttribute(t,i)}removeAttribute(e,t,i){if(i){let r=uy[i];r?e.removeAttributeNS(r,t):e.removeAttribute(`${i}:${t}`)}else e.removeAttribute(t)}addClass(e,t){e.classList.add(t)}removeClass(e,t){e.classList.remove(t)}setStyle(e,t,i,r){let s=t.startsWith("--");s&&(t=t.replace("%NS%",this.cssVarNamespace)),s||r&(Xi.DashCase|Xi.Important)?e.style.setProperty(t,i,r&Xi.Important?"important":""):e.style[t]=i}removeStyle(e,t,i){let r=t.startsWith("--");r&&(t=t.replace("%NS%",this.cssVarNamespace)),r||i&Xi.DashCase?e.style.removeProperty(t):e.style[t]=""}setProperty(e,t,i){e!=null&&(e[t]=i)}setValue(e,t){e.nodeValue=t}listen(e,t,i,r){if(typeof e=="string"&&(e=_r().getGlobalEventTarget(this.doc,e),!e))throw new Ce(-5102,!1);let s=this.decoratePreventDefault(i);return this.tracingService?.wrapEventListener&&(s=this.tracingService.wrapEventListener(e,t,s)),this.eventManager.addEventListener(e,t,s,r)}decoratePreventDefault(e){return t=>{if(t==="__ngUnwrap__")return e;e(t)===!1&&t.preventDefault()}}};function ZS(n){return n.tagName==="TEMPLATE"&&n.content!==void 0}var Qd=class extends zc{hostEl;sharedStylesHost;shadowRoot;constructor(e,t,i,r,s,o,a,c,l){super(e,r,s,a,c),this.hostEl=t,this.sharedStylesHost=l,this.shadowRoot=t.attachShadow({mode:"open"}),this.sharedStylesHost&&this.sharedStylesHost.addHost(this.shadowRoot);let u=i.styles;u=JS(i.id,u).map(f=>f.replace(/%NS%/g,c));for(let f of u){let h=document.createElement("style");o&&h.setAttribute("nonce",o),h.textContent=f,this.shadowRoot.appendChild(h)}let d=i.getExternalStyles?.();if(d)for(let f of d){let h=dy(f,r);o&&h.setAttribute("nonce",o),this.shadowRoot.appendChild(h)}}nodeOrShadowRoot(e){return e===this.hostEl?this.shadowRoot:e}appendChild(e,t){return super.appendChild(this.nodeOrShadowRoot(e),t)}insertBefore(e,t,i){return super.insertBefore(this.nodeOrShadowRoot(e),t,i)}removeChild(e,t){return super.removeChild(null,t)}parentNode(e){return this.nodeOrShadowRoot(super.parentNode(this.nodeOrShadowRoot(e)))}destroy(){this.sharedStylesHost&&this.sharedStylesHost.removeHost(this.shadowRoot)}},Gc=class extends zc{sharedStylesHost;removeStylesOnCompDestroy;styles;styleUrls;constructor(e,t,i,r,s,o,a,c,l){super(e,s,o,a,c),this.sharedStylesHost=t,this.removeStylesOnCompDestroy=r;let u=i.styles,d=l?JS(l,u):u;this.styles=d.map(f=>f.replace(/%NS%/g,c)),this.styleUrls=i.getExternalStyles?.(l)}applyStyles(){this.sharedStylesHost.addStyles(this.styles,this.styleUrls)}destroy(){this.removeStylesOnCompDestroy&&Cg.size===0&&this.sharedStylesHost.removeStyles(this.styles,this.styleUrls)}},ef=class extends Gc{contentAttr;hostAttr;constructor(e,t,i,r,s,o,a,c,l){let u=r+"-"+i.id;super(e,t,i,s,o,a,c,l,u),this.contentAttr=G1(u),this.hostAttr=j1(u)}applyToHost(e){this.applyStyles(),this.setAttribute(e,this.hostAttr,"")}createElement(e,t){let i=super.createElement(e,t);return super.setAttribute(i,this.contentAttr,""),i}};var nf=class n extends Bc{supportsDOMEvents=!0;static makeCurrent(){iy(new n)}onAndCancel(e,t,i,r){return e.addEventListener(t,i,r),()=>{e.removeEventListener(t,i,r)}}dispatchEvent(e,t){e.dispatchEvent(t)}remove(e){e.remove()}createElement(e,t){return t=t||this.getDefaultDocument(),t.createElement(e)}createHtmlDocument(){return document.implementation.createHTMLDocument("fakeTitle")}getDefaultDocument(){return document}isElementNode(e){return e.nodeType===Node.ELEMENT_NODE}isShadowRoot(e){return e instanceof DocumentFragment}getGlobalEventTarget(e,t){return t==="window"?window:t==="document"?e:t==="body"?e.body:null}getBaseHref(e){let t=W1();return t==null?null:$1(t)}resetBaseElement(){jc=null}getUserAgent(){return window.navigator.userAgent}getCookie(e){return cy(document.cookie,e)}},jc=null;function W1(){return jc=jc||document.head.querySelector("base"),jc?jc.getAttribute("href"):null}function $1(n){return new URL(n,document.baseURI).pathname}var QS=["alt","control","meta","shift"],q1={"\b":"Backspace","	":"Tab","\x7F":"Delete","\x1B":"Escape",Del:"Delete",Esc:"Escape",Left:"ArrowLeft",Right:"ArrowRight",Up:"ArrowUp",Down:"ArrowDown",Menu:"ContextMenu",Scroll:"ScrollLock",Win:"OS"},X1={alt:n=>n.altKey,control:n=>n.ctrlKey,meta:n=>n.metaKey,shift:n=>n.shiftKey},eM=(()=>{class n extends Vc{constructor(t){super(t)}supports(t){return n.parseEventName(t)!=null}addEventListener(t,i,r,s){let o=n.parseEventName(i),a=n.eventCallback(o.fullKey,r,this.manager.getZone());return this.manager.getZone().runOutsideAngular(()=>_r().onAndCancel(t,o.domEventName,a,s))}static parseEventName(t){let i=t.toLowerCase().split("."),r=i.shift();if(i.length===0||!(r==="keydown"||r==="keyup"))return null;let s=n._normalizeKey(i.pop()),o="",a=i.indexOf("code");if(a>-1&&(i.splice(a,1),o="code."),QS.forEach(l=>{let u=i.indexOf(l);u>-1&&(i.splice(u,1),o+=l+".")}),o+=s,i.length!=0||s.length===0)return null;let c={};return c.domEventName=r,c.fullKey=o,c}static matchEventFullKeyCode(t,i){let r=q1[t.key]||t.key,s="";return i.indexOf("code.")>-1&&(r=t.code,s="code."),r==null||!r?!1:(r=r.toLowerCase(),r===" "?r="space":r==="."&&(r="dot"),QS.forEach(o=>{if(o!==r){let a=X1[o];a(t)&&(s+=o+".")}}),s+=r,s===i)}static eventCallback(t,i,r){return s=>{n.matchEventFullKeyCode(s,t)&&r.runGuarded(()=>i(s))}}static _normalizeKey(t){return t==="esc"?"escape":t}static \u0275fac=function(i){return new(i||n)(Ze(Wt))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})();async function gy(n,e,t){let i=he({rootComponent:n},Y1(e,t));return US(i)}function Y1(n,e){return{platformRef:e?.platformRef,appProviders:[...eN,...n?.providers??[]],platformProviders:Q1}}function Z1(){nf.makeCurrent()}function K1(){return new pr}function J1(){return Mg(document),document}var Q1=[{provide:bc,useValue:qS},{provide:od,useValue:Z1,multi:!0},{provide:Wt,useFactory:J1}];var eN=[{provide:yc,useValue:"root"},{provide:pr,useFactory:K1},{provide:tf,useClass:Jd,multi:!0},{provide:tf,useClass:eM,multi:!0},my,{provide:qs,useClass:hy},{provide:hy,useExisting:qs},fy,{provide:zs,useExisting:my},[]];var tM=(()=>{class n{_doc;constructor(t){this._doc=t}getTitle(){return this._doc.title}setTitle(t){this._doc.title=t||""}static \u0275fac=function(i){return new(i||n)(Ze(Wt))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();var We="primary",el=Symbol("RouteTitle"),Sy=class{params;constructor(e){this.params=e||{}}has(e){return Object.hasOwn(this.params,e)}get(e){if(this.has(e)){let t=this.params[e];return Array.isArray(t)?t[0]:t}return null}getAll(e){if(this.has(e)){let t=this.params[e];return Array.isArray(t)?t:[t]}return[]}get keys(){return Object.keys(this.params)}};function oa(n){return new Sy(n)}function yy(n,e,t){for(let i=0;i<n.length;i++){let r=n[i],s=e[i];if(r[0]===":")t[r.substring(1)]=s;else if(r!==s.path)return!1}return!0}function nN(n,e,t){let i=t.path.split("/"),r=i.indexOf("**");if(r===-1){if(i.length>n.length||t.pathMatch==="full"&&(e.hasChildren()||i.length<n.length))return null;let c={},l=n.slice(0,i.length);return yy(i,l,c)?{consumed:l,posParams:c}:null}if(r!==i.lastIndexOf("**"))return null;let s=i.slice(0,r),o=i.slice(r+1);if(s.length+o.length>n.length||t.pathMatch==="full"&&e.hasChildren()&&t.path!=="**")return null;let a={};return!yy(s,n.slice(0,s.length),a)||!yy(o,n.slice(n.length-o.length),a)?null:{consumed:n,posParams:a}}function lf(n){return new Promise((e,t)=>{n.pipe(lr()).subscribe({next:i=>e(i),error:i=>t(i)})})}function iN(n,e){if(n.length!==e.length)return!1;for(let t=0;t<n.length;++t)if(!Ki(n[t],e[t]))return!1;return!0}function Ki(n,e){let t=n?My(n):void 0,i=e?My(e):void 0;if(!t||!i||t.length!=i.length)return!1;let r;for(let s=0;s<t.length;s++)if(r=t[s],!uM(n[r],e[r]))return!1;return!0}function My(n){return[...Object.keys(n),...Object.getOwnPropertySymbols(n)]}function uM(n,e){if(Array.isArray(n)&&Array.isArray(e)){if(n.length!==e.length)return!1;let t=[...n].sort(),i=[...e].sort();return t.every((r,s)=>i[s]===r)}else return n===e}function rN(n){return n.length>0?n[n.length-1]:null}function tl(n){return wu(n)?n:$o(n)?Gt(Promise.resolve(n)):Qe(n)}function dM(n){return wu(n)?lf(n):Promise.resolve(n)}var sN={exact:pM,subset:mM},fM={exact:oN,subset:aN,ignored:()=>!0},hM={paths:"exact",fragment:"ignored",matrixParams:"ignored",queryParams:"exact"},uf={paths:"subset",fragment:"ignored",matrixParams:"ignored",queryParams:"subset"};function nM(n,e,t){let i=he(he({},uf),t||{});return sN[i.paths](n.root,e.root,i.matrixParams)&&fM[i.queryParams](n.queryParams,e.queryParams)&&!(i.fragment==="exact"&&n.fragment!==e.fragment)}function oN(n,e){return Ki(n,e)}function pM(n,e,t){if(!Js(n.segments,e.segments)||!of(n.segments,e.segments,t)||n.numberOfChildren!==e.numberOfChildren)return!1;for(let i in e.children)if(!n.children[i]||!pM(n.children[i],e.children[i],t))return!1;return!0}function aN(n,e){return Object.keys(e).length<=Object.keys(n).length&&Object.keys(e).every(t=>uM(n[t],e[t]))}function mM(n,e,t){return gM(n,e,e.segments,t)}function gM(n,e,t,i){if(n.segments.length>t.length){let r=n.segments.slice(0,t.length);return!(!Js(r,t)||e.hasChildren()||!of(r,t,i))}else if(n.segments.length===t.length){if(!Js(n.segments,t)||!of(n.segments,t,i))return!1;for(let r in e.children)if(!n.children[r]||!mM(n.children[r],e.children[r],i))return!1;return!0}else{let r=t.slice(0,n.segments.length),s=t.slice(n.segments.length);return!Js(n.segments,r)||!of(n.segments,r,i)||!n.children[We]?!1:gM(n.children[We],e,s,i)}}function of(n,e,t){return e.every((i,r)=>fM[t](n[r].parameters,i.parameters))}var Ni=class{root;queryParams;fragment;_queryParamMap;constructor(e=new vt([],{}),t={},i=null){this.root=e,this.queryParams=t,this.fragment=i}get queryParamMap(){return this._queryParamMap??=oa(this.queryParams),this._queryParamMap}toString(){return dN.serialize(this)}},vt=class{segments;children;parent=null;constructor(e,t){this.segments=e,this.children=t,Object.values(t).forEach(i=>i.parent=this)}hasChildren(){return this.numberOfChildren>0}get numberOfChildren(){return Object.keys(this.children).length}toString(){return af(this)}},Ks=class{path;parameters;_parameterMap;constructor(e,t){this.path=e,this.parameters=t}get parameterMap(){return this._parameterMap??=oa(this.parameters),this._parameterMap}toString(){return vM(this)}};function cN(n,e){return Js(n,e)&&n.every((t,i)=>Ki(t.parameters,e[i].parameters))}function Js(n,e){return n.length!==e.length?!1:n.every((t,i)=>t.path===e[i].path)}function lN(n,e){let t=[];return Object.entries(n.children).forEach(([i,r])=>{i===We&&(t=t.concat(e(r,i)))}),Object.entries(n.children).forEach(([i,r])=>{i!==We&&(t=t.concat(e(r,i)))}),t}var Ef=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:()=>new Qs})}return n})(),Qs=class{parse(e){let t=new wy(e);return new Ni(t.parseRootSegment(),t.parseQueryParams(),t.parseFragment())}serialize(e){let t=`/${na(e.root,!0)}`;uN(t)&&(t="/");let i=mN(e.queryParams),r=typeof e.fragment=="string"?`#${hN(e.fragment)}`:"";return`${t}${i}${r}`}},iM="http://fake";function uN(n){try{let e=new URL(n,iM);return e.origin!==iM||e.pathname.startsWith("//")}catch{return!0}}var dN=new Qs;function af(n){return n.segments.map(e=>vM(e)).join("/")}function na(n,e){if(!n.hasChildren())return af(n);if(e){let t=n.children[We]?na(n.children[We],!1):"",i=[];return Object.entries(n.children).forEach(([r,s])=>{r!==We&&i.push(`${r}:${na(s,!1)}`)}),i.length>0?`${t}(${i.join("//")})`:t}else{if(Object.keys(n.children).length===1&&n.children[We]!=null)return`${af(n)}/${na(n.children[We],!1)}`;let t=lN(n,(i,r)=>r===We?[fN(na(n.children[We],!1))]:[`${r}:${na(i,!1)}`]);return`${af(n)}/(${t.join("//")})`}}function fN(n){return n.replace(_M,e=>e.replace(/:/g,"%3A"))}function yM(n){return encodeURIComponent(n).replace(/%40/g,"@").replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",")}function rf(n){return yM(n).replace(/%3B/gi,";")}function hN(n){return encodeURI(n)}function by(n){return yM(n).replace(/\(/g,"%28").replace(/\)/g,"%29").replace(/%26/gi,"&")}function cf(n){return decodeURIComponent(n)}function rM(n){return cf(n.replace(/\+/g,"%20"))}function vM(n){return`${by(n.path)}${pN(n.parameters)}`}function pN(n){return Object.entries(n).map(([e,t])=>`;${by(e)}=${by(t)}`).join("")}function mN(n){let e=Object.entries(n).map(([t,i])=>Array.isArray(i)?i.map(r=>`${rf(t)}=${rf(r)}`).join("&"):`${rf(t)}=${rf(i)}`).filter(t=>t);return e.length?`?${e.join("&")}`:""}var vy=1073741824;function df(n,e,t){Number(e)>=32&&!Object.hasOwn(n,vy)&&(n[vy]=t,delete n[vy]),n[e]=t}var _M=/^[^\/()?;#]+/;function _y(n){let e=n.match(_M);return e?e[0]:""}var gN=/^[^\/()?;=#]+/;function yN(n){let e=n.match(gN);return e?e[0]:""}var vN=/^[^=?&#]+/;function _N(n){let e=n.match(vN);return e?e[0]:""}var EN=/^[^&#]+/;function xN(n){let e=n.match(EN);return e?e[0]:""}var wy=class{url;remaining;constructor(e){this.url=e,this.remaining=e}parseRootSegment(){for(;this.consumeOptional("/"););return this.remaining===""||this.peekStartsWith("?")||this.peekStartsWith("#")?new vt([],{}):new vt([],this.parseChildren())}parseQueryParams(){let e={};if(this.consumeOptional("?"))do this.parseQueryParam(e);while(this.consumeOptional("&"));return e}parseFragment(){return this.consumeOptional("#")?decodeURIComponent(this.remaining):null}parseChildren(e=0){if(e>50)throw new Ce(4010,!1);if(this.remaining==="")return{};this.consumeOptional("/");let t=[];for(this.peekStartsWith("(")||t.push(this.parseSegment());this.peekStartsWith("/")&&!this.peekStartsWith("//")&&!this.peekStartsWith("/(");)this.capture("/"),t.push(this.parseSegment());let i={};this.peekStartsWith("/(")&&(this.capture("/"),i=this.parseParens(!0,e));let r={};return this.peekStartsWith("(")&&(r=this.parseParens(!1,e)),(t.length>0||Object.keys(i).length>0)&&(r[We]=new vt(t,i)),r}parseSegment(){let e=_y(this.remaining);if(e===""&&this.peekStartsWith(";"))throw new Ce(4009,!1);return this.capture(e),new Ks(cf(e),this.parseMatrixParams())}parseMatrixParams(){let e={};for(;this.consumeOptional(";");)this.parseParam(e);return e}parseParam(e){let t=yN(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let r=_y(this.remaining);r&&(i=r,this.capture(i))}df(e,cf(t),cf(i))}parseQueryParam(e){let t=_N(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let o=xN(this.remaining);o&&(i=o,this.capture(i))}let r=rM(t),s=rM(i);if(Object.hasOwn(e,r)){let o=e[r];Array.isArray(o)||(o=[o],e[r]=o),o.push(s)}else e[r]=s}parseParens(e,t){let i=Object.create(null);for(this.capture("(");!this.consumeOptional(")")&&this.remaining.length>0;){let r=_y(this.remaining),s=this.remaining[r.length];if(s!=="/"&&s!==")"&&s!==";")throw new Ce(4010,!1);let o;r.indexOf(":")>-1?(o=r.slice(0,r.indexOf(":")),this.capture(o),this.capture(":")):e&&(o=We);let a=this.parseChildren(t+1),c=Object.keys(a).length===1&&a[We]?a[We]:new vt([],a);df(i,o??We,c),this.consumeOptional("//")}return i}peekStartsWith(e){return this.remaining.startsWith(e)}consumeOptional(e){return this.peekStartsWith(e)?(this.remaining=this.remaining.substring(e.length),!0):!1}capture(e){if(!this.consumeOptional(e))throw new Ce(4011,!1)}};function EM(n){return n.segments.length>0?new vt([],{[We]:n}):n}function xM(n){let e=Object.create(null);for(let[i,r]of Object.entries(n.children)){let s=xM(r);if(i===We&&s.segments.length===0&&s.hasChildren())for(let[o,a]of Object.entries(s.children))df(e,o,a);else(s.segments.length>0||s.hasChildren())&&df(e,i,s)}let t=new vt(n.segments,e);return SN(t)}function SN(n){if(n.numberOfChildren===1&&n.children[We]){let e=n.children[We];return new vt(n.segments.concat(e.segments),e.children)}return n}function aa(n){return n instanceof Ni}function MN(n,e,t=null,i=null,r=new Qs){let s=SM(n);return MM(s,e,t,i,r)}function SM(n){let e;function t(s){let o={};for(let c of s.children){let l=t(c);o[c.outlet]=l}let a=new vt(s.url,o);return s===n&&(e=a),a}let i=t(n.root),r=EM(i);return e??r}function MM(n,e,t,i,r){let s=n;for(;s.parent;)s=s.parent;if(e.length===0)return Ey(s,s,s,t,i,r);let o=bN(e);if(o.toRoot())return Ey(s,s,new vt([],{}),t,i,r);let a=wN(o,s,n),c=a.processChildren?$c(a.segmentGroup,a.index,o.commands):wM(a.segmentGroup,a.index,o.commands);return Ey(s,a.segmentGroup,c,t,i,r)}function ff(n){return typeof n=="object"&&n!=null&&!n.outlets&&!n.segmentPath}function Zc(n){return typeof n=="object"&&n!=null&&n.outlets}function sM(n,e,t){n||="\u0275";let i=new Ni;return i.queryParams={[n]:e},t.parse(t.serialize(i)).queryParams[n]}function Ey(n,e,t,i,r,s){let o={};for(let[l,u]of Object.entries(i??{}))u!=null&&(o[l]=Array.isArray(u)?u.map(d=>sM(l,d,s)):sM(l,u,s));let a;n===e?a=t:a=bM(n,e,t);let c=EM(xM(a));return new Ni(c,o,r)}function bM(n,e,t){let i=Object.create(null);return Object.entries(n.children).forEach(([r,s])=>{s===e?i[r]=t:i[r]=bM(s,e,t)}),new vt(n.segments,i)}var hf=class{isAbsolute;numberOfDoubleDots;commands;constructor(e,t,i){if(this.isAbsolute=e,this.numberOfDoubleDots=t,this.commands=i,e&&i.length>0&&ff(i[0]))throw new Ce(4003,!1);let r=i.find(Zc);if(r&&r!==rN(i))throw new Ce(4004,!1)}toRoot(){return this.isAbsolute&&this.commands.length===1&&this.commands[0]=="/"}};function bN(n){if(typeof n[0]=="string"&&n.length===1&&n[0]==="/")return new hf(!0,0,n);let e=0,t=!1,i=n.reduce((r,s,o)=>{if(typeof s=="object"&&s!=null){if(s.outlets){let a={};return Object.entries(s.outlets).forEach(([c,l])=>{a[c]=typeof l=="string"?l.split("/"):l}),[...r,{outlets:a}]}if(s.segmentPath)return[...r,s.segmentPath]}return typeof s!="string"?[...r,s]:o===0?(s.split("/").forEach((a,c)=>{c==0&&a==="."||(c==0&&a===""?t=!0:a===".."?e++:a!=""&&r.push(a))}),r):[...r,s]},[]);return new hf(t,e,i)}var ra=class{segmentGroup;processChildren;index;constructor(e,t,i){this.segmentGroup=e,this.processChildren=t,this.index=i}};function wN(n,e,t){if(n.isAbsolute)return new ra(e,!0,0);if(!t)return new ra(e,!1,NaN);if(t.parent===null)return new ra(t,!0,0);let i=ff(n.commands[0])?0:1,r=t.segments.length-1+i;return TN(t,r,n.numberOfDoubleDots)}function TN(n,e,t){let i=n,r=e,s=t;for(;s>r;){if(s-=r,i=i.parent,!i)throw new Ce(4005,!1);r=i.segments.length}return new ra(i,!1,r-s)}function CN(n){return Zc(n[0])?n[0].outlets:{[We]:n}}function wM(n,e,t){if(n??=new vt([],{}),n.segments.length===0&&n.hasChildren())return $c(n,e,t);let i=DN(n,e,t),r=t.slice(i.commandIndex);if(i.match&&i.pathIndex<n.segments.length){let s=new vt(n.segments.slice(0,i.pathIndex),{});return s.children[We]=new vt(n.segments.slice(i.pathIndex),n.children),$c(s,0,r)}else return i.match&&r.length===0?new vt(n.segments,{}):i.match&&!n.hasChildren()?Ty(n,e,t):i.match?$c(n,0,r):Ty(n,e,t)}function $c(n,e,t){if(t.length===0)return new vt(n.segments,{});{let i=CN(t),r=Object.create(null);if(Object.keys(i).some(s=>s!==We)&&n.children[We]&&n.numberOfChildren===1&&n.children[We].segments.length===0){let s=$c(n.children[We],e,t);return new vt(n.segments,s.children)}return Object.entries(i).forEach(([s,o])=>{typeof o=="string"&&(o=[o]),o!==null&&(r[s]=wM(n.children[s],e,o))}),Object.entries(n.children).forEach(([s,o])=>{i[s]===void 0&&(r[s]=o)}),new vt(n.segments,r)}}function DN(n,e,t){let i=0,r=e,s={match:!1,pathIndex:0,commandIndex:0};for(;r<n.segments.length;){if(i>=t.length)return s;let o=n.segments[r],a=t[i];if(Zc(a))break;let c=`${a}`,l=i<t.length-1?t[i+1]:null;if(r>0&&c===void 0)break;if(c&&l&&typeof l=="object"&&l.outlets===void 0){if(!aM(c,l,o))return s;i+=2}else{if(!aM(c,{},o))return s;i++}r++}return{match:!0,pathIndex:r,commandIndex:i}}function Ty(n,e,t){let i=n.segments.slice(0,e),r=0;for(;r<t.length;){let s=t[r];if(Zc(s)){let c=IN(s.outlets);return new vt(i,c)}if(r===0&&ff(t[0])){let c=n.segments[e];i.push(new Ks(c.path,oM(t[0]))),r++;continue}let o=Zc(s)?s.outlets[We]:`${s}`,a=r<t.length-1?t[r+1]:null;o&&a&&ff(a)?(i.push(new Ks(o,oM(a))),r+=2):(i.push(new Ks(o,{})),r++)}return new vt(i,{})}function IN(n){let e={};return Object.entries(n).forEach(([t,i])=>{typeof i=="string"&&(i=[i]),i!==null&&(e[t]=Ty(new vt([],{}),0,i))}),e}function oM(n){let e={};return Object.entries(n).forEach(([t,i])=>e[t]=`${i}`),e}function aM(n,e,t){return n==t.path&&Ki(e,t.parameters)}var TM=new Fe(""),Cy=class{rootInjector;outlet=null;route=null;children;attachRef=null;get injector(){return this.route?.snapshot._environmentInjector??this.rootInjector}constructor(e){this.rootInjector=e,this.children=new ca(this.rootInjector)}resetChildren(){this.children=new ca(this.rootInjector)}},ca=(()=>{class n{rootInjector;contexts=new Map;constructor(t){this.rootInjector=t}onChildOutletCreated(t,i){let r=this.getOrCreateContext(t);r.outlet=i,this.contexts.set(t,r)}onChildOutletDestroyed(t){let i=this.getContext(t);i&&(i.outlet=null,i.attachRef=null)}onOutletDeactivated(){let t=this.contexts;return this.contexts=new Map,t}onOutletReAttached(t){this.contexts=t}getOrCreateContext(t){let i=this.getContext(t);return i||(i=new Cy(this.rootInjector),this.contexts.set(t,i)),i}getContext(t){return this.contexts.get(t)||null}static \u0275fac=function(i){return new(i||n)(Ze(fn))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),pf=class{_root;constructor(e){this._root=e}get root(){return this._root.value}parent(e){let t=this.pathFromRoot(e);return t.length>1?t[t.length-2]:null}children(e){let t=Dy(e,this._root);return t?t.children.map(i=>i.value):[]}firstChild(e){let t=Dy(e,this._root);return t&&t.children.length>0?t.children[0].value:null}siblings(e){let t=Iy(e,this._root);return t.length<2?[]:t[t.length-2].children.map(r=>r.value).filter(r=>r!==e)}pathFromRoot(e){return Iy(e,this._root).map(t=>t.value)}};function Dy(n,e){if(n===e.value)return e;for(let t of e.children){let i=Dy(n,t);if(i)return i}return null}function Iy(n,e){if(n===e.value)return[e];for(let t of e.children){let i=Iy(n,t);if(i.length)return i.unshift(e),i}return[]}var Pn=class{value;children;constructor(e,t){this.value=e,this.children=t}toString(){return`TreeNode(${this.value})`}};function ia(n){let e={};return n&&n.children.forEach(t=>e[t.value.outlet]=t),e}var mf=class extends pf{snapshot;constructor(e,t){super(e),this.snapshot=t}toString(){return this.snapshot.toString()}};function CM(n,e){let t=AN(n,e),i=new un([new Ks("",{})]),r=new un({}),s=new un({}),o=new un({}),a=new un(""),c=new eo(i,r,o,a,s,We,n,t.root);c.snapshot=t.root;let l=new Pn(c,[]),u=new mf(l,t);return xf(u,l),u}function AN(n,e){let t={},i={},r={},o=new Kc([],t,r,"",i,We,n,null,{},e);return new gf("",new Pn(o,[]))}var eo=class{urlSubject;paramsSubject;queryParamsSubject;fragmentSubject;dataSubject;outlet;component;snapshot;_futureSnapshot;_routerState;_paramMap;_queryParamMap;title;url;params;queryParams;fragment;data;_ownResources;_ownRawResourcesSignal;_resourceContextSignal;resources;_localInjector;pending;paramsSignal;queryParamsSignal;paramMapSignal;queryParamMapSignal;fragmentSignal;dataSignal;constructor(e,t,i,r,s,o,a,c){this.urlSubject=e,this.paramsSubject=t,this.queryParamsSubject=i,this.fragmentSubject=r,this.dataSubject=s,this.outlet=o,this.component=a,this._futureSnapshot=c,this.title=this.dataSubject?.pipe(kt(l=>l[el]))??Qe(void 0),this.url=e,this.params=t,this.queryParams=i,this.fragment=r,this.data=s}get routeConfig(){return this._futureSnapshot.routeConfig}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=this.params.pipe(kt(e=>oa(e))),this._paramMap}get queryParamMap(){return this._queryParamMap??=this.queryParams.pipe(kt(e=>oa(e))),this._queryParamMap}toString(){return this.snapshot?this.snapshot.toString():`Future(${this._futureSnapshot})`}_setPending(e){this._futureSnapshot=e,this.pending?.set(!0)}},RN="always";function Xy(n,e,t){let i,{routeConfig:r}=n;return e!==null&&(t==="always"||r?.path===""||!e.component&&!e.routeConfig?.loadComponent)?i={params:Object.keys(n.params).length===0?e.params:Object.freeze(he(he({},e.params),n.params)),data:Object.freeze(he(he({},e.data),n.data)),resolve:he(he(he(he({},n.data),e.data),r?.data),n._resolvedData)}:i={params:Object.freeze(he({},n.params)),data:Object.freeze(he({},n.data)),resolve:he(he({},n.data),n._resolvedData??{})},r&&IM(r)&&(i.resolve[el]=r.title),i}var Kc=class{url;params;queryParams;fragment;data;outlet;component;routeConfig;_resolve;_resolvedData;_routerState;_paramMap;_queryParamMap;_environmentInjector;resources;get title(){return this.data?.[el]}constructor(e,t,i,r,s,o,a,c,l,u){this.url=e,this.params=t,this.queryParams=i,this.fragment=r,this.data=s,this.outlet=o,this.component=a,this.routeConfig=c,this._resolve=l,this._environmentInjector=u}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=oa(this.params),this._paramMap}get queryParamMap(){return this._queryParamMap??=oa(this.queryParams),this._queryParamMap}toString(){let e=this.url.map(i=>i.toString()).join("/"),t=this.routeConfig?this.routeConfig.path:"";return`Route(url:'${e}', path:'${t}')`}},gf=class extends pf{url;constructor(e,t){super(t),this.url=e,xf(this,t)}toString(){return DM(this._root)}};function xf(n,e){e.value._routerState=n,e.children.forEach(t=>xf(n,t))}function DM(n){let e=n.children.length>0?` { ${n.children.map(DM).join(", ")} } `:"";return`${n.value}${e}`}function xy(n){if(n.snapshot){let e=n.snapshot,t=n._futureSnapshot;n.snapshot=t,Ki(e.queryParams,t.queryParams)||n.queryParamsSubject.next(t.queryParams),e.fragment!==t.fragment&&n.fragmentSubject.next(t.fragment),Ki(e.params,t.params)||n.paramsSubject.next(t.params),iN(e.url,t.url)||n.urlSubject.next(t.url),Ki(e.data,t.data)||n.dataSubject.next(t.data)}else n.snapshot=n._futureSnapshot,n.dataSubject.next(n._futureSnapshot.data)}function Ay(n,e){let t=Ki(n.params,e.params)&&cN(n.url,e.url),i=!n.parent!=!e.parent;return t&&!i&&(!n.parent||Ay(n.parent,e.parent))}function IM(n){return typeof n.title=="string"||n.title===null}var NN=new Fe(""),AM=(()=>{class n{activated=null;get activatedComponentRef(){return this.activated}_activatedRoute=null;isErrorComponentActive=!1;name=We;activateEvents=new In;deactivateEvents=new In;attachEvents=new In;detachEvents=new In;routerOutletData=ny();parentContexts=ae(ca);location=ae(Xs);changeDetector=ae(Xd);inputBinder=ae(Sf,{optional:!0});errorBoundaryHandler=ae(TM,{optional:!0});supportsBindingToComponentInputs=!0;ngOnChanges(t){if(t.name){let{firstChange:i,previousValue:r}=t.name;if(i)return;this.isTrackedInParentContexts(r)&&(this.deactivate(),this.parentContexts.onChildOutletDestroyed(r)),this.initializeOutletWithName()}}ngOnDestroy(){this.isTrackedInParentContexts(this.name)&&this.parentContexts.onChildOutletDestroyed(this.name),this.inputBinder?.unsubscribeFromRouteData(this)}isTrackedInParentContexts(t){return this.parentContexts.getContext(t)?.outlet===this}ngOnInit(){this.initializeOutletWithName()}initializeOutletWithName(){if(this.parentContexts.onChildOutletCreated(this.name,this),this.activated)return;let t=this.parentContexts.getContext(this.name);t?.route&&(t.attachRef?this.attach(t.attachRef,t.route):this.activateWith(t.route,t.injector))}get isActivated(){return!!this.activated}get component(){if(!this.activated)throw new Ce(4012,!1);return this.activated.instance}get activatedRoute(){if(!this.activated)throw new Ce(4012,!1);return this._activatedRoute}get activatedRouteData(){return this._activatedRoute?this._activatedRoute.snapshot.data:{}}detach(){if(!this.activated)throw new Ce(4012,!1);this.isErrorComponentActive=!1,this.location.detach();let t=this.activated;return this.activated=null,this._activatedRoute=null,this.detachEvents.emit(t.instance),t}attach(t,i){this.activated=t,this._activatedRoute=i,this.isErrorComponentActive=!1,this.location.insert(t.hostView),this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),this.attachEvents.emit(t.instance)}deactivate(){this._activatedRoute=null,this.destroyActivatedComponent()}activateWith(t,i){if(this.isActivated)throw new Ce(4013,!1);this._activatedRoute=t,this.isErrorComponentActive=!1;let s=t.snapshot.component,o=this.parentContexts.getOrCreateContext(this.name).children,a=this.errorBoundaryHandler,c=a?(u,d)=>{a.handleError(u,d,this,t,i,o)}:void 0,l;try{l=this.activateComponent(s,t,i,o,c)}catch(u){if(c){c(u);return}throw u}this.changeDetector.markForCheck(),this.activateEvents.emit(l.instance)}destroyActivatedComponent(){if(!this.activated)return;let t=this.component,i=this.isErrorComponentActive;this.inputBinder?.unsubscribeFromRouteData(this),this.activated.destroy(),this.activated=null,this.isErrorComponentActive=!1,i||this.deactivateEvents.emit(t)}activateComponent(t,i,r,s,o){let a=this.location.createComponent(t,{index:this.location.length,injector:new Ry(i,s,this.location.injector,this.routerOutletData),environmentInjector:r,onError:o});return this.activated=a,this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),a}static \u0275fac=function(i){return new(i||n)};static \u0275dir=Bd({type:n,selectors:[["router-outlet"]],inputs:{name:"name",routerOutletData:[1,"routerOutletData"]},outputs:{activateEvents:"activate",deactivateEvents:"deactivate",attachEvents:"attach",detachEvents:"detach"},exportAs:["outlet"],features:[Nd]})}return n})(),Ry=class{route;childContexts;parent;outletData;constructor(e,t,i,r){this.route=e,this.childContexts=t,this.parent=i,this.outletData=r}get(e,t){return e===eo?this.route:e===ca?this.childContexts:e===NN?this.outletData:this.parent.get(e,t)}},Sf=new Fe("");var RM=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275cmp=yr({type:n,selectors:[["ng-component"]],exportAs:["emptyRouterOutlet"],decls:1,vars:0,template:function(i,r){i&1&&Zo(0,"router-outlet")},dependencies:[AM],encapsulation:2,changeDetection:1})}return n})();function Yy(n){let e=n.children&&n.children.map(Yy),t=e?at(he({},n),{children:e}):he({},n);return!t.component&&!t.loadComponent&&(e||t.loadChildren)&&t.outlet&&t.outlet!==We&&(t.component=RM),t}var qc="imperative",mn=(function(n){return n[n.NavigationStart=0]="NavigationStart",n[n.NavigationEnd=1]="NavigationEnd",n[n.NavigationCancel=2]="NavigationCancel",n[n.NavigationError=3]="NavigationError",n[n.RoutesRecognized=4]="RoutesRecognized",n[n.ResolveStart=5]="ResolveStart",n[n.ResolveEnd=6]="ResolveEnd",n[n.GuardsCheckStart=7]="GuardsCheckStart",n[n.GuardsCheckEnd=8]="GuardsCheckEnd",n[n.RouteConfigLoadStart=9]="RouteConfigLoadStart",n[n.RouteConfigLoadEnd=10]="RouteConfigLoadEnd",n[n.ChildActivationStart=11]="ChildActivationStart",n[n.ChildActivationEnd=12]="ChildActivationEnd",n[n.ActivationStart=13]="ActivationStart",n[n.ActivationEnd=14]="ActivationEnd",n[n.Scroll=15]="Scroll",n[n.NavigationSkipped=16]="NavigationSkipped",n})(mn||{}),pi=class{id;url;constructor(e,t){this.id=e,this.url=t}},la=class extends pi{type=mn.NavigationStart;navigationTrigger;restoredState;constructor(e,t,i="imperative",r=null){super(e,t),this.navigationTrigger=i,this.restoredState=r}toString(){return`NavigationStart(id: ${this.id}, url: '${this.url}')`}},qr=class extends pi{urlAfterRedirects;type=mn.NavigationEnd;constructor(e,t,i){super(e,t),this.urlAfterRedirects=i}toString(){return`NavigationEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}')`}},xn=(function(n){return n[n.Redirect=0]="Redirect",n[n.SupersededByNewNavigation=1]="SupersededByNewNavigation",n[n.NoDataFromResolver=2]="NoDataFromResolver",n[n.GuardRejected=3]="GuardRejected",n[n.Aborted=4]="Aborted",n})(xn||{}),yf=(function(n){return n[n.IgnoredSameUrlNavigation=0]="IgnoredSameUrlNavigation",n[n.IgnoredByUrlHandlingStrategy=1]="IgnoredByUrlHandlingStrategy",n})(yf||{}),Ri=class extends pi{reason;code;type=mn.NavigationCancel;constructor(e,t,i,r){super(e,t),this.reason=i,this.code=r}toString(){return`NavigationCancel(id: ${this.id}, url: '${this.url}')`}};function NM(n){return n instanceof Ri&&(n.code===xn.Redirect||n.code===xn.SupersededByNewNavigation)}var Xr=class extends pi{reason;code;type=mn.NavigationSkipped;constructor(e,t,i,r){super(e,t),this.reason=i,this.code=r}},ua=class extends pi{error;target;type=mn.NavigationError;constructor(e,t,i,r){super(e,t),this.error=i,this.target=r}toString(){return`NavigationError(id: ${this.id}, url: '${this.url}', error: ${this.error})`}},vf=class extends pi{urlAfterRedirects;state;type=mn.RoutesRecognized;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`RoutesRecognized(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Ny=class extends pi{urlAfterRedirects;state;type=mn.GuardsCheckStart;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`GuardsCheckStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Py=class extends pi{urlAfterRedirects;state;shouldActivate;type=mn.GuardsCheckEnd;constructor(e,t,i,r,s){super(e,t),this.urlAfterRedirects=i,this.state=r,this.shouldActivate=s}toString(){return`GuardsCheckEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state}, shouldActivate: ${this.shouldActivate})`}},Oy=class extends pi{urlAfterRedirects;state;type=mn.ResolveStart;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Ly=class extends pi{urlAfterRedirects;state;type=mn.ResolveEnd;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Fy=class{route;type=mn.RouteConfigLoadStart;constructor(e){this.route=e}toString(){return`RouteConfigLoadStart(path: ${this.route.path})`}},ky=class{route;type=mn.RouteConfigLoadEnd;constructor(e){this.route=e}toString(){return`RouteConfigLoadEnd(path: ${this.route.path})`}},Uy=class{snapshot;type=mn.ChildActivationStart;constructor(e){this.snapshot=e}toString(){return`ChildActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},By=class{snapshot;type=mn.ChildActivationEnd;constructor(e){this.snapshot=e}toString(){return`ChildActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Hy=class{snapshot;type=mn.ActivationStart;constructor(e){this.snapshot=e}toString(){return`ActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Vy=class{snapshot;type=mn.ActivationEnd;constructor(e){this.snapshot=e}toString(){return`ActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}};var da=class{},Jc=class{},fa=class{url;navigationBehaviorOptions;constructor(e,t){this.url=e,this.navigationBehaviorOptions=t}};function PN(n){return!(n instanceof da)&&!(n instanceof fa)&&!(n instanceof Jc)}function ON(n,e,t){let i=new Set,r=Qc(n,e._root,t?t._root:void 0,i);return{newlyCreatedRoutes:i,state:new mf(r,e)}}function Qc(n,e,t,i){if(t&&n.shouldReuseRoute(e.value,t.value.snapshot)){let r=t.value;r._setPending(e.value);let s=LN(n,e,t,i);return new Pn(r,s)}else{if(n.shouldAttach(e.value)){let o=n.retrieve(e.value);if(o!==null){let a=o.route;return a.value._setPending(e.value),a.children=e.children.map(c=>Qc(n,c,void 0,i)),a}}let r=FN(e.value);r._setPending(e.value),i.add(r);let s=e.children.map(o=>Qc(n,o,void 0,i));return new Pn(r,s)}}function LN(n,e,t,i){return e.children.map(r=>{for(let s of t.children)if(n.shouldReuseRoute(r.value,s.value.snapshot))return Qc(n,r,s,i);return Qc(n,r,void 0,i)})}function FN(n){return new eo(new un(n.url),new un(n.params),new un(n.queryParams),new un(n.fragment),new un(n.data),n.outlet,n.component,n)}var Yr=class n extends Error{redirectTo;navigationBehaviorOptions;constructor(e,t){super(),this.redirectTo=e,this.navigationBehaviorOptions=t,Object.setPrototypeOf(this,n.prototype)}},PM="ngNavigationCancelingError";function Xc(n,e){let{redirectTo:t,navigationBehaviorOptions:i}=aa(e)?{redirectTo:e,navigationBehaviorOptions:void 0}:e,r=OM(!1,xn.Redirect);return r.url=t,r.navigationBehaviorOptions=i,r}function OM(n,e){let t=new Error(`NavigationCancelingError: ${n||""}`);return t[PM]=!0,t.cancellationCode=e,t}function kN(n){return LM(n)&&aa(n.url)}function LM(n){return!!n&&n[PM]}var zy=class{routeReuseStrategy;futureState;currState;forwardEvent;inputBindingEnabled;constructor(e,t,i,r,s){this.routeReuseStrategy=e,this.futureState=t,this.currState=i,this.forwardEvent=r,this.inputBindingEnabled=s}activate(e){xf(this.futureState,this.futureState._root);let t=this.futureState._root,i=this.currState?this.currState._root:null;this.deactivateChildRoutes(t,i,e),xy(this.futureState.root),this.activateChildRoutes(t,i,e)}deactivateChildRoutes(e,t,i){let r=ia(t);e.children.forEach(s=>{let o=s.value.outlet;this.deactivateRoutes(s,r[o],i),delete r[o]}),Object.values(r).forEach(s=>{this.deactivateRouteAndItsChildren(s,i)})}deactivateRoutes(e,t,i){let r=e.value,s=t?t.value:null;if(r===s)if(r.component){let o=i.getContext(r.outlet);o&&this.deactivateChildRoutes(e,t,o.children)}else this.deactivateChildRoutes(e,t,i);else s&&this.deactivateRouteAndItsChildren(t,i)}deactivateRouteAndItsChildren(e,t){!t.getContext(e.value.outlet)?.outlet?.isErrorComponentActive&&e.value.component&&this.routeReuseStrategy.shouldDetach(e.value.snapshot)?this.detachAndStoreRouteSubtree(e,t):this.deactivateRouteAndOutlet(e,t)}detachAndStoreRouteSubtree(e,t){let i=t.getContext(e.value.outlet),r=i&&e.value.component?i.children:t,s=ia(e);for(let o of Object.values(s))this.deactivateRouteAndItsChildren(o,r);if(i&&i.outlet){let o=i.outlet.detach(),a=i.children.contexts;i.resetChildren(),this.routeReuseStrategy.store(e.value.snapshot,{componentRef:o,route:e,contexts:a})}}deactivateRouteAndOutlet(e,t){let i=t.getContext(e.value.outlet),r=i&&e.value.component?i.children:t,s=ia(e);for(let o of Object.values(s))this.deactivateRouteAndItsChildren(o,r);i&&(i.outlet&&(i.outlet.deactivate(),i.children.onOutletDeactivated()),i.attachRef=null,i.route=null),e.value._localInjector?.destroy()}activateChildRoutes(e,t,i){let r=ia(t);e.children.forEach(s=>{this.activateRoutes(s,r[s.value.outlet],i),this.forwardEvent(new Vy(s.value.snapshot))}),e.children.length&&this.forwardEvent(new By(e.value.snapshot))}activateRoutes(e,t,i){let r=e.value,s=t?t.value:null;if(xy(r),r===s)if(r.component){let o=i.getOrCreateContext(r.outlet);o.outlet?.isErrorComponentActive&&(o.outlet.deactivate(),o.outlet.activateWith(r,o.injector)),this.activateChildRoutes(e,t,o.children)}else this.activateChildRoutes(e,t,i);else if(r.component){let o=i.getOrCreateContext(r.outlet);if(this.routeReuseStrategy.shouldAttach(r.snapshot)){let a=this.routeReuseStrategy.retrieve(r.snapshot);this.routeReuseStrategy.store(r.snapshot,null),o.children.onOutletReAttached(a.contexts),o.attachRef=a.componentRef,o.route=a.route.value,o.outlet&&o.outlet.attach(a.componentRef,a.route.value),xy(a.route.value),this.activateChildRoutes(e,null,o.children)}else o.attachRef=null,o.route=r,o.outlet&&o.outlet.activateWith(r,o.injector),this.activateChildRoutes(e,null,o.children)}else this.activateChildRoutes(e,null,i)}},_f=class{path;route;constructor(e){this.path=e,this.route=this.path[this.path.length-1]}},sa=class{component;route;constructor(e,t){this.component=e,this.route=t}};function UN(n,e,t){let i=n._root,r=e?e._root:null;return Wc(i,r,t,[i.value])}function BN(n){let e=n.routeConfig?n.routeConfig.canActivateChild:null;return!e||e.length===0?null:{node:n,guards:e}}function pa(n,e){let t=Symbol(),i=e.get(n,t);return i===t?typeof n=="function"&&!om(n)?n:e.get(n):i}function Wc(n,e,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let s=ia(e);return n.children.forEach(o=>{HN(o,s[o.value.outlet],t,i.concat([o.value]),r),delete s[o.value.outlet]}),Object.entries(s).forEach(([o,a])=>Yc(a,t.getContext(o),t,r)),r}function HN(n,e,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let s=n.value,o=e?e.value:null,a=t?t.getContext(n.value.outlet):null;if(o&&s.routeConfig===o.routeConfig){let c=VN(o,s,s.routeConfig.runGuardsAndResolvers);c?r.canActivateChecks.push(new _f(i)):(s.data=o.data,s._resolvedData=o._resolvedData),s.component?Wc(n,e,a?a.children:null,i,r):Wc(n,e,t,i,r),c&&a&&a.outlet&&a.outlet.isActivated&&r.canDeactivateChecks.push(new sa(a.outlet.component,o))}else o&&Yc(e,a,t,r),r.canActivateChecks.push(new _f(i)),s.component?Wc(n,null,a?a.children:null,i,r):Wc(n,null,t,i,r);return r}function VN(n,e,t){if(typeof t=="function")return hn(e._environmentInjector,()=>t(n,e));switch(t){case"pathParamsChange":return!Js(n.url,e.url);case"pathParamsOrQueryParamsChange":return!Js(n.url,e.url)||!Ki(n.queryParams,e.queryParams);case"always":return!0;case"paramsOrQueryParamsChange":return!Ay(n,e)||!Ki(n.queryParams,e.queryParams);default:return!Ay(n,e)}}function Yc(n,e,t,i){let r=ia(n),s=n.value;Object.entries(r).forEach(([o,a])=>{s.component?e?Yc(a,e.children.getContext(o),e.children,i):Yc(a,null,null,i):Yc(a,t?t.getContext(o):null,t,i)}),s.component?e&&e.outlet&&e.outlet.isActivated?i.canDeactivateChecks.push(new sa(e.outlet.component,s)):i.canDeactivateChecks.push(new sa(null,s)):i.canDeactivateChecks.push(new sa(null,s))}function nl(n){return typeof n=="function"}function zN(n){return typeof n=="boolean"}function GN(n){return n&&nl(n.canLoad)}function jN(n){return n&&nl(n.canActivate)}function WN(n){return n&&nl(n.canActivateChild)}function $N(n){return n&&nl(n.canDeactivate)}function qN(n){return n&&nl(n.canMatch)}function FM(n){return n instanceof Ts||n?.name==="EmptyError"}var sf=Symbol("INITIAL_VALUE");function ha(){return Vn(n=>Tu(n.map(e=>e.pipe(Lr(1),wo(t=>{if(t instanceof Yr)return Qe(t);throw t}),jp(sf)))).pipe(kt(e=>{for(let t of e)if(t!==!0){if(t===sf)return sf;if(t===!1||XN(t))return t}return!0}),cr(e=>e!==sf),Lr(1)))}function XN(n){return aa(n)||n instanceof Yr}function kM(n){return new rt(e=>{if(n.aborted){e.next(),e.complete();return}let t=()=>{e.next(),e.complete()};return n.addEventListener("abort",t),()=>n.removeEventListener("abort",t)})}function UM(n){return uc(kM(n))}function YN(n){return Cn(e=>{let{targetSnapshot:t,currentSnapshot:i,guards:{canActivateChecks:r,canDeactivateChecks:s}}=e;return s.length===0&&r.length===0?Qe(at(he({},e),{guardsResult:!0})):ZN(s,t,i).pipe(Cn(o=>o&&zN(o)?KN(t,r,n):Qe(o)),kt(o=>at(he({},e),{guardsResult:o})))})}function ZN(n,e,t){return Gt(n).pipe(Cn(i=>nP(i.component,i.route,t,e)),lr(i=>i!==!0,!0))}function KN(n,e,t){return Gt(e).pipe(Cu(i=>bo(QN(i.route.parent,t),JN(i.route,t),tP(n,i.path),eP(n,i.route))),lr(i=>i!==!0,!0))}function JN(n,e){return n!==null&&e&&e(new Hy(n)),Qe(!0)}function QN(n,e){return n!==null&&e&&e(new Uy(n)),Qe(!0)}function eP(n,e){let t=e.routeConfig?e.routeConfig.canActivate:null;if(!t||t.length===0)return Qe(!0);let i=t.map(r=>lc(()=>{let s=e._environmentInjector,o=pa(r,s),a=jN(o)?o.canActivate(e,n):hn(s,()=>o(e,n));return tl(a).pipe(lr())}));return Qe(i).pipe(ha())}function tP(n,e){let t=e[e.length-1],r=e.slice(0,e.length-1).reverse().map(s=>BN(s)).filter(s=>s!==null).map(s=>lc(()=>{let o=s.guards.map(a=>{let c=s.node._environmentInjector,l=pa(a,c),u=WN(l)?l.canActivateChild(t,n):hn(c,()=>l(t,n));return tl(u).pipe(lr())});return Qe(o).pipe(ha())}));return Qe(r).pipe(ha())}function nP(n,e,t,i){let r=e&&e.routeConfig?e.routeConfig.canDeactivate:null;if(!r||r.length===0)return Qe(!0);let s=r.map(o=>{let a=e._environmentInjector,c=pa(o,a);return Zy(()=>$N(c)?c.canDeactivate(n,e,t,i):hn(a,()=>c(n,e,t,i))).pipe(lr())});return Qe(s).pipe(ha())}function iP(n,e,t,i,r){let s=e.canLoad;if(s===void 0||s.length===0)return Qe(!0);let o=s.map(a=>{let c=pa(a,n),l=Zy(()=>GN(c)?c.canLoad(e,t):hn(n,()=>c(e,t)));return r?l.pipe(UM(r)):l});return Qe(o).pipe(ha(),BM(i))}function Zy(n){try{return tl(n())}catch(e){return new rt(t=>t.error(e))}}function BM(n){return du(ci(e=>{if(typeof e!="boolean")throw Xc(n,e)}),kt(e=>e===!0))}function rP(n,e,t,i,r,s){let o=e.canMatch;if(!o||o.length===0)return Qe(!0);let a=o.map(c=>{let l=pa(c,n);return Zy(()=>qN(l)?l.canMatch(e,t,r):hn(n,()=>l(e,t,r))).pipe(UM(s))});return Qe(a).pipe(ha(),BM(i))}function sP(n){return Vn(e=>{let t=HM(e.targetRouterState._root,n);return t.length===0?Qe(e):Gt(Promise.all(t).then(()=>e))})}function HM(n,e){let t=[],i=n.value,r=i._futureSnapshot;if(r.routeConfig?._loadedComponent)r.component=r.routeConfig._loadedComponent,i.component=r.routeConfig._loadedComponent;else if(r.routeConfig?.loadComponent){let s=r._environmentInjector;t.push(e.loadComponent(s,r.routeConfig).then(o=>{r.component=o,i.component=o}))}for(let s of n.children)t.push(...HM(s,e));return t}var Zi=class{urlTree;constructor(e){this.urlTree=e}};function oP(n){throw new Ce(4e3,!1)}function aP(n){throw OM(!1,xn.GuardRejected)}var Gy=class{urlSerializer;urlTree;constructor(e,t){this.urlSerializer=e,this.urlTree=t}async lineralizeSegments(e,t){let i=[],r=t.root;for(;;){if(i=i.concat(r.segments),r.numberOfChildren===0)return i;if(r.numberOfChildren>1||!r.children[We])throw oP(`${e.redirectTo}`);r=r.children[We]}}async applyRedirectCommands(e,t,i,r,s){let o=await cP(t,r,s);if(o instanceof Ni)return new Zi(o);let a=this.applyRedirectCreateUrlTree(o,this.urlSerializer.parse(o),e,i);return o[0]==="/"?new Zi(a):a}applyRedirectCreateUrlTree(e,t,i,r){let s=this.createSegmentGroup(e,t.root,i,r);return new Ni(s,this.createQueryParams(t.queryParams,this.urlTree.queryParams),t.fragment)}createQueryParams(e,t){let i={};return Object.entries(e).forEach(([r,s])=>{if(typeof s=="string"&&s[0]===":"){let a=s.substring(1);i[r]=t[a]}else i[r]=s}),i}createSegmentGroup(e,t,i,r){let s=this.createSegments(e,t.segments,i,r),o=Object.create(null);return Object.entries(t.children).forEach(([a,c])=>{o[a]=this.createSegmentGroup(e,c,i,r)}),new vt(s,o)}createSegments(e,t,i,r){return t.map(s=>s.path[0]===":"?this.findPosParam(e,s,r):this.findOrReturn(s,i))}findPosParam(e,t,i){let r=i[t.path.substring(1)];if(!r)throw new Ce(4001,!1);return r}findOrReturn(e,t){let i=0;for(let r of t){if(r.path===e.path)return t.splice(i),r;i++}return e}};function cP(n,e,t){if(typeof n=="string")return Promise.resolve(n);let i=n;return lf(tl(hn(t,()=>i(e))))}function VM(n,e){return n.providers&&!n._injector&&(n._injector=kc(n.providers,e,`Route: ${n.path}`)),n._injector??e}function Ji(n){return n.outlet||We}function lP(n,e){let t=n.filter(i=>Ji(i)===e);return t.push(...n.filter(i=>Ji(i)!==e)),t}var jy={matched:!1,consumedSegments:[],remainingSegments:[],parameters:{},positionalParamSegments:{}};function zM(n){return{routeConfig:n.routeConfig,url:n.url,params:n.params,queryParams:n.queryParams,fragment:n.fragment,data:n.data,outlet:n.outlet,title:n.title,paramMap:n.paramMap,queryParamMap:n.queryParamMap}}function uP(n,e,t,i,r,s,o){let a=GM(n,e,t);if(!a.matched)return Qe(a);let c=zM(s(a));return i=VM(e,i),rP(i,e,t,r,c,o).pipe(kt(l=>l===!0?a:he({},jy)))}function GM(n,e,t){if(e.path==="")return e.pathMatch==="full"&&(n.hasChildren()||t.length>0)?he({},jy):{matched:!0,consumedSegments:[],remainingSegments:t,parameters:{},positionalParamSegments:{}};let r=(e.matcher||nN)(t,n,e);if(!r)return he({},jy);let s={};Object.entries(r.posParams??{}).forEach(([a,c])=>{s[a]=c.path});let o=r.consumed.length>0?he(he({},s),r.consumed[r.consumed.length-1].parameters):s;return{matched:!0,consumedSegments:r.consumed,remainingSegments:t.slice(r.consumed.length),parameters:o,positionalParamSegments:r.posParams??{}}}function cM(n,e,t,i){return t.length>0&&hP(n,t,i)?{segmentGroup:new vt(e,fP(i,new vt(t,n.children))),slicedSegments:[]}:t.length===0&&pP(n,t,i)?{segmentGroup:new vt(n.segments,dP(n,t,i,n.children)),slicedSegments:t}:{segmentGroup:new vt(n.segments,n.children),slicedSegments:t}}function dP(n,e,t,i){let r={};for(let s of t)if(Mf(n,e,s)&&!i[Ji(s)]){let o=new vt([],{});r[Ji(s)]=o}return he(he({},i),r)}function fP(n,e){let t={};t[We]=e;for(let i of n)if(i.path===""&&Ji(i)!==We){let r=new vt([],{});t[Ji(i)]=r}return t}function hP(n,e,t){return t.some(i=>Mf(n,e,i)&&Ji(i)!==We)}function pP(n,e,t){return t.some(i=>Mf(n,e,i))}function Mf(n,e,t){return(n.hasChildren()||e.length>0)&&t.pathMatch==="full"?!1:t.path===""}function mP(n,e,t){return e.length===0&&!n.hasChildren()}var Wy=class{},Wn=class{segmentGroup;constructor(e=null){this.segmentGroup=e}};async function gP(n,e,t,i,r,s,o,a){return new $y(n,e,t,i,r,o,s,a).recognize()}var yP=31,$y=class{injector;configLoader;rootComponentType;config;urlTree;paramsInheritanceStrategy;urlSerializer;abortSignal;applyRedirects;absoluteRedirectCount=0;allowRedirects=!0;queryParams;constructor(e,t,i,r,s,o,a,c){this.injector=e,this.configLoader=t,this.rootComponentType=i,this.config=r,this.urlTree=s,this.paramsInheritanceStrategy=o,this.urlSerializer=a,this.abortSignal=c,this.applyRedirects=new Gy(this.urlSerializer,this.urlTree),this.queryParams=Object.freeze(he({},this.urlTree.queryParams))}noMatchError(e){return new Ce(4002,`'${e.segmentGroup}'`)}async recognize(){let e=cM(this.urlTree.root,[],[],this.config).segmentGroup,{children:t,rootSnapshot:i}=await this.match(e),r=new Pn(i,t),s=new gf("",r),o=MN(i,[],this.urlTree.queryParams,this.urlTree.fragment);return o.queryParams=this.urlTree.queryParams,s.url=this.urlSerializer.serialize(o),{state:s,tree:o}}async match(e){let t=new Kc([],Object.freeze({}),this.queryParams,this.urlTree.fragment,Object.freeze({}),We,this.rootComponentType,null,{},this.injector),i=await this.processSegmentGroup(this.injector,this.config,e,We,t);if(i instanceof Zi)return this.absoluteRedirectCount++,this.absoluteRedirectCount>yP&&(this.allowRedirects=!1),this.urlTree=i.urlTree,this.queryParams=Object.freeze(he({},this.urlTree.queryParams)),this.match(i.urlTree.root);if(i instanceof Wn)throw this.noMatchError(i);return{children:i,rootSnapshot:t}}async processSegmentGroup(e,t,i,r,s){if(i.segments.length===0&&i.hasChildren())return this.processChildren(e,t,i,s);let o=await this.processSegment(e,t,i,i.segments,r,!0,s);return o instanceof Wn||o instanceof Zi?o:o instanceof Pn?[o]:[]}async processChildren(e,t,i,r){let s=[];for(let c of Object.keys(i.children))c==="primary"?s.unshift(c):s.push(c);let o=[];for(let c of s){let l=i.children[c],u=lP(t,c),d=await this.processSegment(e,u,l,l.segments,c,!0,r);if(d instanceof Wn||d instanceof Zi)return d;d instanceof Pn&&o.push(d)}let a=jM(o);return vP(a),a}async processSegment(e,t,i,r,s,o,a){for(let c of t)try{let l=await this.processSegmentAgainstRoute(c._injector??e,t,c,i,r,s,o,a);if(l instanceof Wn)continue;return l}catch(l){if(FM(l))continue;throw l}return mP(i,r)?new Wy:new Wn(i)}async processSegmentAgainstRoute(e,t,i,r,s,o,a,c){return Ji(i)!==o&&(o===We||!Mf(r,s,i)||!i.children?.length&&!i.loadChildren||s.length===0&&!r.hasChildren())?new Wn:i.redirectTo===void 0?this.matchSegmentAgainstRoute(e,r,i,s,o,c):this.allowRedirects&&a?this.expandSegmentAgainstRouteUsingRedirect(e,r,t,i,s,o,c):new Wn}async expandSegmentAgainstRouteUsingRedirect(e,t,i,r,s,o,a){let{matched:c,parameters:l,consumedSegments:u,positionalParamSegments:d,remainingSegments:f}=GM(t,r,s);if(!c)return new Wn;let h=this.createSnapshot(e,r,s,l,a);if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let g=await this.applyRedirects.applyRedirectCommands(u,r.redirectTo,d,zM(h),e);if(g instanceof Zi)return g;let E=await this.applyRedirects.lineralizeSegments(r,g);return this.processSegment(e,i,t,E.concat(f),o,!1,a)}createSnapshot(e,t,i,r,s){let o=new Kc(i,r,this.queryParams,this.urlTree.fragment,xP(t),Ji(t),t.component??t._loadedComponent??null,t,SP(t),e),a=Xy(o,s,this.paramsInheritanceStrategy);return o.params=a.params,o.data=a.data,o}async matchSegmentAgainstRoute(e,t,i,r,s,o){if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let a=I=>this.createSnapshot(e,i,I.consumedSegments,I.parameters,o),c=await lf(uP(t,i,r,e,this.urlSerializer,a,this.abortSignal));if(i.path==="**"&&(t.children={}),!c?.matched)return new Wn;e=VM(i,e);let{routes:l}=await this.getChildConfig(e,i,r),u=i._loadedInjector??e,{parameters:d,consumedSegments:f,remainingSegments:h}=c,g=this.createSnapshot(e,i,f,d,o),E=Ji(i)===s,{segmentGroup:p,slicedSegments:m}=E?cM(t,f,h,l):{segmentGroup:t,slicedSegments:h};if(E&&m.length===0&&p.hasChildren()){let I=await this.processChildren(u,l,p,g);return I instanceof Wn||I instanceof Zi?I:new Pn(g,I)}if(E&&l.length===0&&m.length===0)return new Pn(g,[]);let x=await this.processSegment(u,l,p,m,E?We:s,!0,g);return x instanceof Wn||x instanceof Zi?x:!E&&!(x instanceof Pn)?new Wn:new Pn(g,x instanceof Pn?[x]:[])}async getChildConfig(e,t,i){if(t.children)return{routes:t.children,injector:e};if(t.loadChildren){if(t._loadedRoutes!==void 0){let s=t._loadedNgModuleFactory;return s&&!t._loadedInjector&&(t._loadedInjector=s.create(e).injector),{routes:t._loadedRoutes,injector:t._loadedInjector}}if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);if(await lf(iP(e,t,i,this.urlSerializer,this.abortSignal))){let s=await this.configLoader.loadChildren(e,t);return t._loadedRoutes=s.routes,t._loadedInjector=s.injector,t._loadedNgModuleFactory=s.factory,s}throw aP(t)}return{routes:[],injector:e}}};function vP(n){n.sort((e,t)=>e.value.outlet===We?-1:t.value.outlet===We?1:e.value.outlet.localeCompare(t.value.outlet))}function _P(n){let e=n.value.routeConfig;return e&&e.path===""}function jM(n){let e=[],t=new Set;for(let r of n){if(!_P(r)){e.push(r);continue}let s=e.find(o=>r.value.routeConfig===o.value.routeConfig);s!==void 0?(s.children.push(...r.children),t.add(s)):e.push(r)}for(let r of t){let s=jM(r.children);e.push(new Pn(r.value,s))}let i=e.filter(r=>!t.has(r));return EP(i),i}function EP(n){let e=Object.create(null);n.forEach(t=>{let i=e[t.value.outlet];if(i){let r=i.url.map(o=>o.toString()).join("/"),s=t.value.url.map(o=>o.toString()).join("/");throw new Ce(4006,!1)}e[t.value.outlet]=t.value})}function xP(n){return n.data||{}}function SP(n){return n.resolve||{}}function MP(n,e,t,i,r,s,o){return Cn(async a=>{let{state:c,tree:l}=await gP(n,e,t,i,a.extractedUrl,r,s,o);return at(he({},a),{targetSnapshot:c,urlAfterRedirects:l})})}function bP(n){return Cn(e=>{let{targetSnapshot:t,guards:{canActivateChecks:i}}=e;if(!i.length)return Qe(e);let r=new Set(i.map(a=>a.route)),s=new Set;for(let a of r)if(!s.has(a))for(let c of WM(a))s.add(c);let o=0;return Gt(s).pipe(Cu(a=>r.has(a)?wP(a,t,n):(a.data=Xy(a,a.parent,n).resolve,Qe(void 0))),ci(()=>o++),Du(1),Cn(a=>o===s.size?Qe(e):dn))})}function WM(n){let e=n.children.map(t=>WM(t)).flat();return[n,...e]}function wP(n,e,t){let i=n.routeConfig,r=i?.title!==void 0&&!IM(i)?at(he({},n._resolve),{[el]:i.title}):n._resolve;return lc(()=>(n.data=Xy(n,n.parent,t).resolve,TP(r,n,e).pipe(kt(s=>(n._resolvedData=s,n.data=he(he({},n.data),s),null)))))}function TP(n,e,t){let i=My(n);if(i.length===0)return Qe({});let r={};return Gt(i).pipe(Cn(s=>CP(n[s],e,t).pipe(lr(),ci(o=>{if(o instanceof Yr)throw Xc(new Qs,o);r[s]=o}))),Du(1),kt(()=>r),wo(s=>FM(s)?dn:zp(s)))}function CP(n,e,t){let i=e._environmentInjector,r=pa(n,i),s=r.resolve?r.resolve(e,t):hn(i,()=>r(e,t));return tl(s)}var $M=new Fe("");function qM(n){return Vn(e=>{let t=n(e);return t?Gt(t).pipe(kt(()=>e)):Qe(e)})}var XM=(()=>{class n{buildTitle(t){let i,r=t.root;for(;r!==void 0;)i=this.getResolvedTitleForRoute(r)??i,r=r.children.find(s=>s.outlet===We);return i}getResolvedTitleForRoute(t){return t.data[el]}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:()=>ae(DP)})}return n})(),DP=(()=>{class n extends XM{title;constructor(t){super(),this.title=t}updateTitle(t){let i=this.buildTitle(t);i!==void 0&&this.title.setTitle(i)}static \u0275fac=function(i){return new(i||n)(Ze(tM))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),bf=new Fe("",{factory:()=>({})}),wf=new Fe(""),YM=(()=>{class n{componentLoaders=new WeakMap;childrenLoaders=new WeakMap;onLoadStartListener;onLoadEndListener;compiler=ae(Jg);async loadComponent(t,i){if(this.componentLoaders.get(i))return this.componentLoaders.get(i);if(i._loadedComponent)return Promise.resolve(i._loadedComponent);this.onLoadStartListener&&this.onLoadStartListener(i);let r=(async()=>{try{let s=await dM(hn(t,()=>i.loadComponent())),o=await ZM(ty(s));return this.onLoadEndListener&&this.onLoadEndListener(i),i._loadedComponent=o,o}finally{this.componentLoaders.delete(i)}})();return this.componentLoaders.set(i,r),r}loadChildren(t,i){if(this.childrenLoaders.get(i))return this.childrenLoaders.get(i);if(i._loadedRoutes)return Promise.resolve({routes:i._loadedRoutes,injector:i._loadedInjector});this.onLoadStartListener&&this.onLoadStartListener(i);let r=(async()=>{try{let s=await IP(i,this.compiler,t,this.onLoadEndListener);return i._loadedRoutes=s.routes,i._loadedInjector=s.injector,i._loadedNgModuleFactory=s.factory,s}finally{this.childrenLoaders.delete(i)}})();return this.childrenLoaders.set(i,r),r}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();async function IP(n,e,t,i){let r=await dM(hn(t,()=>n.loadChildren())),s=await ZM(ty(r)),o;s instanceof Ud||Array.isArray(s)?o=s:o=await e.compileModuleAsync(s),i&&i(n);let a,c,l=!1,u;return Array.isArray(o)?(c=o,l=!0):(a=o.create(t).injector,u=o,c=a.get(wf,[],{optional:!0,self:!0}).flat()),{routes:c.map(Yy),injector:a,factory:u}}async function ZM(n){return n}var Ky=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:()=>ae(AP)})}return n})(),AP=(()=>{class n{shouldProcessUrl(t){return!0}extract(t){return t}merge(t,i){return t}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})(),KM=new Fe("");var RP=()=>{},JM=new Fe(""),QM=(()=>{class n{currentNavigation=Rn(null,{equal:()=>!1});currentTransition=null;lastSuccessfulNavigation=Rn(null);events=new zt;transitionAbortWithErrorSubject=new zt;configLoader=ae(YM);environmentInjector=ae(fn);destroyRef=ae(li);urlSerializer=ae(Ef);rootContexts=ae(ca);location=ae(ea);inputBindingEnabled=ae(Sf,{optional:!0})!==null;titleStrategy=ae(XM);options=ae(bf,{optional:!0})||{};paramsInheritanceStrategy=this.options.paramsInheritanceStrategy||RN;urlHandlingStrategy=ae(Ky);createViewTransition=ae(KM,{optional:!0});navigationErrorHandler=ae(JM,{optional:!0});routerResourcesFeature=ae($M,{optional:!0});navigationId=0;get hasRequestedNavigation(){return this.navigationId!==0}transitions;afterPreactivation=()=>Qe(void 0);rootComponentType=null;destroyed=!1;constructor(){let t=r=>this.events.next(new Fy(r)),i=r=>this.events.next(new ky(r));this.configLoader.onLoadEndListener=i,this.configLoader.onLoadStartListener=t,this.destroyRef.onDestroy(()=>{this.destroyed=!0})}complete(){this.destroyed=!0,this.transitions?.complete()}handleNavigationRequest(t){let i=++this.navigationId;vr(()=>{this.transitions?.next(at(he({},t),{extractedUrl:this.urlHandlingStrategy.extract(t.rawUrl),targetSnapshot:null,targetRouterState:null,guards:{canActivateChecks:[],canDeactivateChecks:[]},guardsResult:null,id:i,routesRecognizeHandler:{},beforeActivateHandler:{}}))})}setupNavigations(t){return this.transitions=new un(null),this.transitions.pipe(cr(i=>i!==null),Vn(i=>{let r=!0,s=!1,o=new AbortController,a=()=>!s&&this.currentTransition?.id===i.id;return Qe(i).pipe(Vn(c=>{if(this.navigationId>i.id)return this.cancelNavigationTransition(i,"",xn.SupersededByNewNavigation),dn;this.currentTransition=i;let l=this.lastSuccessfulNavigation();this.currentNavigation.set({id:c.id,initialUrl:c.rawUrl,extractedUrl:c.extractedUrl,targetBrowserUrl:typeof c.extras.browserUrl=="string"?this.urlSerializer.parse(c.extras.browserUrl):c.extras.browserUrl,trigger:c.source,extras:c.extras,previousNavigation:l?at(he({},l),{previousNavigation:null}):null,abort:()=>o.abort(),routesRecognizeHandler:c.routesRecognizeHandler,beforeActivateHandler:c.beforeActivateHandler});let u=!t.navigated||this.isUpdatingInternalState()||this.isUpdatedBrowserUrl(),d=c.extras.onSameUrlNavigation??t.onSameUrlNavigation;if(!u&&d!=="reload")return this.events.next(new Xr(c.id,this.urlSerializer.serialize(c.rawUrl),"",yf.IgnoredSameUrlNavigation)),c.resolve(!1),dn;if(this.urlHandlingStrategy.shouldProcessUrl(c.rawUrl))return Qe(c).pipe(Vn(f=>(this.events.next(new la(f.id,this.urlSerializer.serialize(f.extractedUrl),f.source,f.restoredState)),f.id!==this.navigationId?dn:Promise.resolve(f))),MP(this.environmentInjector,this.configLoader,this.rootComponentType,t.config,this.urlSerializer,this.paramsInheritanceStrategy,o.signal),ci(f=>{i.targetSnapshot=f.targetSnapshot,i.urlAfterRedirects=f.urlAfterRedirects,this.currentNavigation.update(h=>(h.finalUrl=f.urlAfterRedirects,h)),this.events.next(new Jc)}),Vn(f=>Gt(i.routesRecognizeHandler.deferredHandle??Qe(void 0)).pipe(kt(()=>f))),ci(()=>{let f=new vf(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);this.events.next(f)}));if(u&&this.urlHandlingStrategy.shouldProcessUrl(c.currentRawUrl)){let{id:f,extractedUrl:h,source:g,restoredState:E,extras:p}=c,m=new la(f,this.urlSerializer.serialize(h),g,E);this.events.next(m);let x=CM(this.rootComponentType,this.environmentInjector).snapshot;return this.currentTransition=i=at(he({},c),{targetSnapshot:x,urlAfterRedirects:h,extras:at(he({},p),{skipLocationChange:!1,replaceUrl:!1})}),this.currentNavigation.update(I=>(I.finalUrl=h,I)),Qe(i)}else return this.events.next(new Xr(c.id,this.urlSerializer.serialize(c.extractedUrl),"",yf.IgnoredByUrlHandlingStrategy)),c.resolve(!1),dn}),kt(c=>{let l=new Ny(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);return this.events.next(l),this.currentTransition=i=at(he({},c),{guards:UN(c.targetSnapshot,c.currentSnapshot,this.rootContexts)}),i}),YN(c=>this.events.next(c)),Vn(c=>{if(i.guardsResult=c.guardsResult,c.guardsResult&&typeof c.guardsResult!="boolean")throw Xc(this.urlSerializer,c.guardsResult);let l=new Py(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot,!!c.guardsResult);if(this.events.next(l),!a())return dn;if(!c.guardsResult)return this.cancelNavigationTransition(c,"",xn.GuardRejected),dn;if(c.guards.canActivateChecks.length===0)return Qe(c);let u=new Oy(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);if(this.events.next(u),!a())return dn;let d=!1;return Qe(c).pipe(bP(this.paramsInheritanceStrategy),ci({next:()=>{d=!0;let f=new Ly(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);this.events.next(f)},complete:()=>{d||this.cancelNavigationTransition(c,"",xn.NoDataFromResolver)}}))}),Vn(c=>{let{newlyCreatedRoutes:l,state:u}=ON(t.routeReuseStrategy,c.targetSnapshot,c.currentRouterState);return this.currentTransition=i=c=at(he({},c),{targetRouterState:u,newlyCreatedRoutes:l}),this.currentNavigation.update(d=>(d.targetRouterState=u,d)),Qe(c)}),Vn(c=>{let l=Qe(c).pipe(sP(this.configLoader));if(!this.routerResourcesFeature)return l;let u=Qe(c).pipe(this.routerResourcesFeature.setupAndRunResources(o.signal));return Tu([l,u]).pipe(kt(()=>c))}),qM(()=>this.afterPreactivation()),Vn(()=>{let{currentSnapshot:c,targetSnapshot:l}=i,u=this.createViewTransition?.(this.environmentInjector,c.root,l.root,i.hasUAVisualTransition);return u?Gt(u).pipe(kt(()=>i)):Qe(i)}),Lr(1),Vn(c=>{r=!1,this.events.next(new da);let l=i.beforeActivateHandler.deferredHandle;return l?Gt(l.then(()=>c)):Qe(c)}),ci(c=>{new zy(t.routeReuseStrategy,i.targetRouterState,i.currentRouterState,l=>this.events.next(l),this.inputBindingEnabled).activate(this.rootContexts),c.newlyCreatedRoutes?.clear(),a()&&(eb(c.targetRouterState),s=!0,this.currentNavigation.update(l=>(l.abort=RP,l)),this.lastSuccessfulNavigation.set(vr(this.currentNavigation)),this.events.next(new qr(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects))),this.titleStrategy?.updateTitle(c.targetRouterState.snapshot),c.resolve(!0))}),uc(kM(o.signal).pipe(cr(()=>!s&&r),ci(()=>{this.cancelNavigationTransition(i,o.signal.reason+"",xn.Aborted)}))),ci({complete:()=>{s=!0}}),uc(this.transitionAbortWithErrorSubject.pipe(ci(c=>{throw c}))),Gp(()=>{o.abort(),s||this.cancelNavigationTransition(i,"",xn.SupersededByNewNavigation),this.currentTransition?.id===i.id&&(this.currentNavigation.set(null),this.currentTransition=null)}),wo(c=>{if(s=!0,lM(i),this.destroyed||this.environmentInjector.destroyed)return i.resolve(!1),dn;if(c instanceof Yr&&(c=Xc(this.urlSerializer,c)),LM(c))this.events.next(new Ri(i.id,this.urlSerializer.serialize(i.extractedUrl),c.message,c.cancellationCode)),kN(c)?this.events.next(new fa(c.url,c.navigationBehaviorOptions)):i.resolve(!1);else{let l=new ua(i.id,this.urlSerializer.serialize(i.extractedUrl),c,i.targetSnapshot??void 0);try{let u=hn(this.environmentInjector,()=>this.navigationErrorHandler?.(l));if(u instanceof Yr){let{message:d,cancellationCode:f}=Xc(this.urlSerializer,u);this.events.next(new Ri(i.id,this.urlSerializer.serialize(i.extractedUrl),d,f)),this.events.next(new fa(u.redirectTo,u.navigationBehaviorOptions))}else throw this.events.next(l),c}catch(u){this.options.resolveNavigationPromiseOnError?i.resolve(!1):i.reject(u)}}return dn}))}))}cancelNavigationTransition(t,i,r){if(lM(t),!this.destroyed&&!this.environmentInjector.destroyed){let s=new Ri(t.id,this.urlSerializer.serialize(t.extractedUrl),i,r);this.events.next(s)}t.resolve(!1)}isUpdatingInternalState(){return this.currentTransition?.extractedUrl.toString()!==this.currentTransition?.currentUrlTree.toString()}isUpdatedBrowserUrl(){let t=this.urlHandlingStrategy.extract(this.urlSerializer.parse(this.location.path(!0))),i=vr(this.currentNavigation),r=i?.targetBrowserUrl??i?.extractedUrl;return t.toString()!==r?.toString()&&!i?.extras.skipLocationChange}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();function NP(n){return n!==qc}function lM(n){for(let e of n.newlyCreatedRoutes??[])e._localInjector?.destroy(),e._localInjector=void 0;eb(n.targetRouterState)}function eb(n){if(!n)return;let e=t=>{t.value.pending?.set(!1),t.children.forEach(e)};e(n._root)}var tb=new Fe("");var PP=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:()=>ae(OP)})}return n})(),qy=class{shouldDetach(e){return!1}store(e,t){}shouldAttach(e){return!1}retrieve(e){return null}shouldReuseRoute(e,t){return e.routeConfig===t.routeConfig}shouldDestroyInjector(e){return!0}},OP=(()=>{class n extends qy{static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})(),Jy=(()=>{class n{urlSerializer=ae(Ef);options=ae(bf,{optional:!0})||{};canceledNavigationResolution=this.options.canceledNavigationResolution||"replace";location=ae(ea);urlHandlingStrategy=ae(Ky);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";currentUrlTree=new Ni;getCurrentUrlTree(){return this.currentUrlTree}rawUrlTree=this.currentUrlTree;getRawUrlTree(){return this.rawUrlTree}createBrowserPath({finalUrl:t,initialUrl:i,targetBrowserUrl:r}){let s=t!==void 0?this.urlHandlingStrategy.merge(t,i):i,o=r??s;return o instanceof Ni?this.urlSerializer.serialize(o):o}routerUrlState(t){return t?.targetBrowserUrl===void 0||t?.finalUrl===void 0?{}:{\u0275routerUrl:this.urlSerializer.serialize(t.finalUrl)}}commitTransition({targetRouterState:t,finalUrl:i,initialUrl:r}){i&&t?(this.currentUrlTree=i,this.rawUrlTree=this.urlHandlingStrategy.merge(i,r),this.routerState=t):this.rawUrlTree=r}routerState=CM(null,ae(fn));getRouterState(){return this.routerState}_stateMemento=this.createStateMemento();get stateMemento(){return this._stateMemento}updateStateMemento(){this._stateMemento=this.createStateMemento()}createStateMemento(){return{rawUrlTree:this.rawUrlTree,currentUrlTree:this.currentUrlTree,routerState:this.routerState}}restoredState(){return this.location.getState()}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:()=>ae(LP)})}return n})(),LP=(()=>{class n extends Jy{currentPageId=0;lastSuccessfulId=-1;get browserPageId(){return this.canceledNavigationResolution!=="computed"?this.currentPageId:this.restoredState()?.\u0275routerPageId??this.currentPageId}registerNonRouterCurrentEntryChangeListener(t){return this.location.subscribe(i=>{i.type==="popstate"&&setTimeout(()=>{t(i.url,i.state,"popstate",{replaceUrl:!0},i.hasUAVisualTransition)})})}handleRouterEvent(t,i){t instanceof la?this.updateStateMemento():t instanceof Xr?this.commitTransition(i):t instanceof vf?this.urlUpdateStrategy==="eager"&&(i.extras.skipLocationChange||this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof da?(this.commitTransition(i),this.urlUpdateStrategy==="deferred"&&!i.extras.skipLocationChange&&this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof Ri?NM(t)?t.code===xn.Redirect&&this.routerState===i.targetRouterState&&this.resetInternalState(i):this.restoreHistory(i):t instanceof ua?this.restoreHistory(i,!0):t instanceof qr&&(this.lastSuccessfulId=t.id,this.currentPageId=this.browserPageId)}setBrowserUrl(t,i){let{extras:r,id:s}=i,{replaceUrl:o,state:a}=r;if(this.location.isCurrentPathEqualTo(t)||o){let c=this.browserPageId,l=he(he({},a),this.generateNgRouterState(s,c,i));this.location.replaceState(t,"",l)}else{let c=he(he({},a),this.generateNgRouterState(s,this.browserPageId+1,i));this.location.go(t,"",c)}}restoreHistory(t,i=!1){if(this.canceledNavigationResolution==="computed"){let r=this.browserPageId,s=this.currentPageId-r;s!==0&&this.lastSuccessfulId!==-1?this.location.historyGo(s):this.getCurrentUrlTree()===t.finalUrl&&s===0&&(this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}else this.canceledNavigationResolution==="replace"&&(i&&this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}resetInternalState({finalUrl:t}){this.routerState=this.stateMemento.routerState,this.currentUrlTree=this.stateMemento.currentUrlTree,this.rawUrlTree=this.urlHandlingStrategy.merge(this.currentUrlTree,t??this.rawUrlTree)}resetUrlToCurrentUrlTree(){this.location.replaceState(this.urlSerializer.serialize(this.getRawUrlTree()),"",this.generateNgRouterState(this.lastSuccessfulId,this.currentPageId))}generateNgRouterState(t,i,r){return this.canceledNavigationResolution==="computed"?he({navigationId:t,\u0275routerPageId:i},this.routerUrlState(r)):he({navigationId:t},this.routerUrlState(r))}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();function nb(n,e){n.events.pipe(cr(t=>t instanceof qr||t instanceof Ri||t instanceof ua||t instanceof Xr),kt(t=>t instanceof qr||t instanceof Xr?0:(t instanceof Ri?t.code===xn.Redirect||t.code===xn.SupersededByNewNavigation:!1)?2:1),cr(t=>t!==2),Lr(1)).subscribe(()=>{e()})}var Qy=(()=>{class n{get currentUrlTree(){return this.stateManager.getCurrentUrlTree()}get rawUrlTree(){return this.stateManager.getRawUrlTree()}disposed=!1;nonRouterCurrentEntryChangeSubscription;console=ae(jg);stateManager=ae(Jy);options=ae(bf,{optional:!0})||{};pendingTasks=ae(Gr);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";navigationTransitions=ae(QM);urlSerializer=ae(Ef);location=ae(ea);urlHandlingStrategy=ae(Ky);injector=ae(fn);_events=new zt;get events(){return this._events}get routerState(){return this.stateManager.getRouterState()}navigated=!1;routeReuseStrategy=ae(PP);injectorCleanup=ae(tb,{optional:!0});onSameUrlNavigation=this.options.onSameUrlNavigation||"ignore";config=ae(wf,{optional:!0})?.flat()??[];componentInputBindingEnabled=!!ae(Sf,{optional:!0});currentNavigation=this.navigationTransitions.currentNavigation.asReadonly();constructor(){this.resetConfig(this.config),this.subscribeToNavigationEvents(),this.eventsSubscription.add(this.navigationTransitions.setupNavigations(this).subscribe({error:()=>{}}))}eventsSubscription=new ln;subscribeToNavigationEvents(){let t=this.navigationTransitions.events.subscribe(i=>{try{let r=this.navigationTransitions.currentTransition,s=vr(this.navigationTransitions.currentNavigation);if(r!==null&&s!==null){if(this.stateManager.handleRouterEvent(i,s),i instanceof Ri&&i.code!==xn.Redirect&&i.code!==xn.SupersededByNewNavigation)this.navigated=!0;else if(i instanceof qr)this.navigated=!0,this.injectorCleanup?.(this.routeReuseStrategy,this.routerState,this.config);else if(i instanceof fa){let o=i.navigationBehaviorOptions,a=this.urlHandlingStrategy.merge(i.url,r.currentRawUrl),c=he({scroll:r.extras.scroll,focusReset:r.extras.focusReset,browserUrl:r.extras.browserUrl,info:r.extras.info,skipLocationChange:r.extras.skipLocationChange,replaceUrl:r.extras.replaceUrl||this.urlUpdateStrategy==="eager"||NP(r.source)},o);this.scheduleNavigation(a,qc,null,c,r.hasUAVisualTransition,{resolve:r.resolve,reject:r.reject,promise:r.promise})}}PN(i)&&this._events.next(i)}catch(r){this.navigationTransitions.transitionAbortWithErrorSubject.next(r)}});this.eventsSubscription.add(t)}resetRootComponentType(t){this.routerState.root.component=t,this.navigationTransitions.rootComponentType=t}initialNavigation(){this.setUpLocationChangeListener(),this.navigationTransitions.hasRequestedNavigation||this.navigateToSyncWithBrowser(this.location.path(!0),qc,this.stateManager.restoredState(),{replaceUrl:!0})}setUpLocationChangeListener(){this.nonRouterCurrentEntryChangeSubscription??=this.stateManager.registerNonRouterCurrentEntryChangeListener((t,i,r,s,o)=>{this.navigateToSyncWithBrowser(t,r,i,s,o)})}navigateToSyncWithBrowser(t,i,r,s,o){let a=r?.navigationId?r:null,c=r?.\u0275routerUrl??t;if(r?.\u0275routerUrl&&(s=at(he({},s),{browserUrl:t})),r){let u=he({},r);delete u.navigationId,delete u.\u0275routerPageId,delete u.\u0275routerUrl,Object.keys(u).length!==0&&(s.state=u)}let l=this.parseUrl(c);this.scheduleNavigation(l,i,a,s,o).catch(u=>{this.disposed||this.injector.get(Ci)(u)})}get url(){return this.serializeUrl(this.currentUrlTree)}getCurrentNavigation(){return vr(this.navigationTransitions.currentNavigation)}get lastSuccessfulNavigation(){return this.navigationTransitions.lastSuccessfulNavigation}resetConfig(t){this.config=t.map(Yy),this.navigated=!1}ngOnDestroy(){this.dispose()}dispose(){this._events.unsubscribe(),this.navigationTransitions.complete(),this.nonRouterCurrentEntryChangeSubscription?.unsubscribe(),this.nonRouterCurrentEntryChangeSubscription=void 0,this.disposed=!0,this.eventsSubscription.unsubscribe()}createUrlTree(t,i={}){let{relativeTo:r,queryParams:s,fragment:o,queryParamsHandling:a,preserveFragment:c}=i,l=c?this.currentUrlTree.fragment:o,u=null;switch(a??this.options.defaultQueryParamsHandling){case"merge":u=he(he({},this.currentUrlTree.queryParams),s);break;case"preserve":u=this.currentUrlTree.queryParams;break;default:u=s||null}let d;try{let f=r?r.snapshot:this.routerState.snapshot.root;d=SM(f)}catch{(typeof t[0]!="string"||t[0][0]!=="/")&&(t=[]),d=this.currentUrlTree.root}return MM(d,t,u,l??null,this.urlSerializer)}navigateByUrl(t,i={skipLocationChange:!1}){let r=aa(t)?t:this.parseUrl(t),s=this.urlHandlingStrategy.merge(r,this.rawUrlTree);return this.scheduleNavigation(s,qc,null,i)}navigate(t,i={skipLocationChange:!1}){return FP(t),this.navigateByUrl(this.createUrlTree(t,i),i)}serializeUrl(t){return this.urlSerializer.serialize(t)}parseUrl(t){try{return this.urlSerializer.parse(t)}catch{return this.console.warn(Do(4018,!1)),this.urlSerializer.parse("/")}}isActive(t,i){let r;if(i===!0?r=he({},hM):i===!1?r=he({},uf):r=he(he({},uf),i),aa(t))return nM(this.currentUrlTree,t,r);let s=this.parseUrl(t);return nM(this.currentUrlTree,s,r)}scheduleNavigation(t,i,r,s,o,a){if(this.disposed)return Promise.resolve(!1);let c,l,u;a?(c=a.resolve,l=a.reject,u=a.promise):u=new Promise((f,h)=>{c=f,l=h});let d=this.pendingTasks.add();return nb(this,()=>{queueMicrotask(()=>this.pendingTasks.remove(d))}),this.navigationTransitions.handleNavigationRequest({source:i,restoredState:r,currentUrlTree:this.currentUrlTree,currentRawUrl:this.currentUrlTree,rawUrl:t,extras:s,hasUAVisualTransition:o,resolve:c,reject:l,promise:u,currentSnapshot:this.routerState.snapshot,currentRouterState:this.routerState}),u.catch(Promise.reject.bind(Promise))}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Xt({token:n,factory:n.\u0275fac})}return n})();function FP(n){for(let e=0;e<n.length;e++)if(n[e]==null)throw new Ce(4008,!1)}var kP=new Fe("");function ev(n,...e){return Fr([{provide:wf,multi:!0,useValue:n},{provide:eo,useFactory:UP},{provide:Hd,multi:!0,useFactory:BP},e.map(t=>t.\u0275providers)])}function UP(){return ae(Qy).routerState.root}function BP(){let n=ae(Kn);return e=>{let t=n.get(qo);if(e!==t.components[0])return;let i=n.get(Qy),r=n.get(HP);n.get(VP)===1&&i.initialNavigation(),n.get(zP,null,{optional:!0})?.setUpPreloading(),n.get(kP,null,{optional:!0})?.init(),i.resetRootComponentType(t.componentTypes[0]),r.closed||(r.next(),r.complete(),r.unsubscribe())}}var HP=new Fe("",{factory:()=>new zt}),VP=new Fe("",{factory:()=>1});var zP=new Fe("");var ib=[];var rb={providers:[Vm(),Zg(),ev(ib)]};var Ob=0,Av=1,Lb=2;var ao=1,Fb=2,Wa=3,ls=0,gn=1,ai=2,co=0,$a=1,Rv=2,Nv=3,Pv=4,kb=5;var lo=100,Ub=101,Bb=102,Hb=103,Vb=104,zb=200,Gb=201,jb=202,Wb=203,Ov=204,Lv=205,$b=206,qb=207,Xb=208,Yb=209,Zb=210,Kb=211,Jb=212,Qb=213,ew=214,Jf=0,Qf=1,eh=2,Ra=3,th=4,nh=5,ih=6,rh=7,wh=0,tw=1,nw=2,rr=0,Fv=1,kv=2,Uv=3,Ll=4,Bv=5,Hv=6,Vv=7;var zv=300,uo=301,qa=302,Th=303,Ch=304,Na=1e3,er=1001,sh=1002,on=1003,iw=1004;var Fl=1005;var On=1006,Dh=1007;var Ir=1008;var Yn=1009,Gv=1010,jv=1011,Xa=1012,Ih=1013,Bi=1014,_i=1015,Hi=1016,Ah=1017,Rh=1018,fo=1020,Wv=35902,$v=35899,qv=1021,Xv=1022,Vi=1023,Tr=1026,Ar=1027,Nh=1028,Ph=1029,us=1030,Oh=1031;var Lh=1033,kl=33776,Ul=33777,Bl=33778,Hl=33779,Fh=35840,kh=35841,Uh=35842,Bh=35843,Hh=36196,Vh=37492,zh=37496,Gh=37488,jh=37489,Vl=37490,Wh=37491,$h=37808,qh=37809,Xh=37810,Yh=37811,Zh=37812,Kh=37813,Jh=37814,Qh=37815,ep=37816,tp=37817,np=37818,ip=37819,rp=37820,sp=37821,op=36492,ap=36494,cp=36495,lp=36283,up=36284,zl=36285,dp=36286;var fl=2300,oh=2301,Yf=2302,xv=2303,Sv=2400,Mv=2401,bv=2402;var rw=3200;var Gl=0,sw=1,Rr="",sn="srgb",hl="srgb-linear",pl="linear",_t="srgb";var Zf=7680;var ow=519,aw=512,cw=513,lw=514,Yv=515,uw=516,dw=517,Zv=518,Kv=519,fw=35044;var Jv="300 es",gi=2e3,Pa=2001;function jP(n){for(let e=n.length-1;e>=0;--e)if(n[e]>=65535)return!0;return!1}function WP(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}function Oa(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function hw(){let n=Oa("canvas");return n.style.display="block",n}var sb={},La=null;function Qv(...n){let e="THREE."+n.shift();La?La("log",e,...n):console.log(e,...n)}function pw(n){let e=n[0];if(typeof e=="string"&&e.startsWith("TSL:")){let t=n[1];t&&t.isStackTrace?n[0]+=" "+t.getLocation():n[1]='Stack trace not available. Enable "THREE.Node.captureStackTrace" to capture stack traces.'}return n}function ke(...n){n=pw(n);let e="THREE."+n.shift();if(La)La("warn",e,...n);else{let t=n[0];t&&t.isStackTrace?console.warn(t.getError(e)):console.warn(e,...n)}}function He(...n){n=pw(n);let e="THREE."+n.shift();if(La)La("error",e,...n);else{let t=n[0];t&&t.isStackTrace?console.error(t.getError(e)):console.error(e,...n)}}function ll(...n){let e=n.join(" ");e in sb||(sb[e]=!0,ke(...n))}function mw(n,e,t){return new Promise(function(i,r){function s(){switch(n.clientWaitSync(e,n.SYNC_FLUSH_COMMANDS_BIT,0)){case n.WAIT_FAILED:r();break;case n.TIMEOUT_EXPIRED:setTimeout(s,t);break;default:i()}}setTimeout(s,t)})}var gw={[Jf]:Jf,[eh]:ih,[th]:th,[Ra]:nh,[Qf]:Qf,[ih]:eh,[rh]:rh,[nh]:Ra},tr=class{addEventListener(e,t){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[e]===void 0&&(i[e]=[]),i[e].indexOf(t)===-1&&i[e].push(t)}hasEventListener(e,t){let i=this._listeners;return i===void 0?!1:i[e]!==void 0&&i[e].indexOf(t)!==-1}removeEventListener(e,t){let i=this._listeners;if(i===void 0)return;let r=i[e];if(r!==void 0){let s=r.indexOf(t);s!==-1&&r.splice(s,1)}}dispatchEvent(e){let t=this._listeners;if(t===void 0)return;let i=t[e.type];if(i!==void 0){e.target=this;let r=i.slice(0);for(let s=0,o=r.length;s<o;s++)r[s].call(this,e);e.target=null}}},Sn=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"],ob=1234567,ul=Math.PI/180,Fa=180/Math.PI;function Ya(){let n=Math.random()*4294967295|0,e=Math.random()*4294967295|0,t=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(Sn[n&255]+Sn[n>>8&255]+Sn[n>>16&255]+Sn[n>>24&255]+"-"+Sn[e&255]+Sn[e>>8&255]+"-"+Sn[e>>16&15|64]+Sn[e>>24&255]+"-"+Sn[t&63|128]+Sn[t>>8&255]+"-"+Sn[t>>16&255]+Sn[t>>24&255]+Sn[i&255]+Sn[i>>8&255]+Sn[i>>16&255]+Sn[i>>24&255]).toLowerCase()}function ot(n,e,t){return Math.max(e,Math.min(t,n))}function e0(n,e){return(n%e+e)%e}function $P(n,e,t,i,r){return i+(n-e)*(r-i)/(t-e)}function qP(n,e,t){return n!==e?(t-n)/(e-n):0}function dl(n,e,t){return(1-t)*n+t*e}function XP(n,e,t,i){return dl(n,e,1-Math.exp(-t*i))}function YP(n,e=1){return e-Math.abs(e0(n,e*2)-e)}function ZP(n,e,t){return n<=e?0:n>=t?1:(n=(n-e)/(t-e),n*n*(3-2*n))}function KP(n,e,t){return n<=e?0:n>=t?1:(n=(n-e)/(t-e),n*n*n*(n*(n*6-15)+10))}function JP(n,e){return n+Math.floor(Math.random()*(e-n+1))}function QP(n,e){return n+Math.random()*(e-n)}function eO(n){return n*(.5-Math.random())}function tO(n){n!==void 0&&(ob=n);let e=ob+=1831565813;return e=Math.imul(e^e>>>15,e|1),e^=e+Math.imul(e^e>>>7,e|61),((e^e>>>14)>>>0)/4294967296}function nO(n){return n*ul}function iO(n){return n*Fa}function rO(n){return n>0&&Number.isInteger(n)&&2**Math.round(Math.log2(n))===n}function sO(n){return Math.pow(2,Math.ceil(Math.log(n)/Math.LN2))}function t0(n){return Math.pow(2,Math.floor(Math.log(n)/Math.LN2))}function oO(n,e,t,i,r){let s=Math.cos,o=Math.sin,a=s(t/2),c=o(t/2),l=s((e+i)/2),u=o((e+i)/2),d=s((e-i)/2),f=o((e-i)/2),h=s((i-e)/2),g=o((i-e)/2);switch(r){case"XYX":n.set(a*u,c*d,c*f,a*l);break;case"YZY":n.set(c*f,a*u,c*d,a*l);break;case"ZXZ":n.set(c*d,c*f,a*u,a*l);break;case"XZX":n.set(a*u,c*g,c*h,a*l);break;case"YXY":n.set(c*h,a*u,c*g,a*l);break;case"ZYZ":n.set(c*g,c*h,a*u,a*l);break;default:ke("MathUtils: .setQuaternionFromProperEuler() encountered an unknown order: "+r)}}function n0(n){switch(n.constructor){case Uint32Array:return 4294967295;case Uint16Array:return 65535;case Uint8Array:case Uint8ClampedArray:return 255;case Int32Array:return 2147483647;case Int16Array:return 32767;case Int8Array:return 127;default:return}}function yw(n,e){if(e.constructor===Float32Array)return n;let t=n0(e);if(t===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.max(n/t,-1)}function vw(n,e){if(e.constructor===Float32Array)return n;let t=n0(e);if(t===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.round(n*t)}var i0={DEG2RAD:ul,RAD2DEG:Fa,generateUUID:Ya,clamp:ot,euclideanModulo:e0,mapLinear:$P,inverseLerp:qP,lerp:dl,damp:XP,pingpong:YP,smoothstep:ZP,smootherstep:KP,randInt:JP,randFloat:QP,randFloatSpread:eO,seededRandom:tO,degToRad:nO,radToDeg:iO,isPowerOfTwo:rO,ceilPowerOfTwo:sO,floorPowerOfTwo:t0,setQuaternionFromProperEuler:oO,normalize:vw,denormalize:yw},tt=class{static{this.prototype.isVector2=!0}constructor(e=0,t=0){this.x=e,this.y=t}get width(){return this.x}set width(e){this.x=e}get height(){return this.y}set height(e){this.y=e}set(e,t){return this.x=e,this.y=t,this}setScalar(e){return this.x=e,this.y=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;default:throw new Error("THREE.Vector2: index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;default:throw new Error("THREE.Vector2: index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y)}copy(e){return this.x=e.x,this.y=e.y,this}add(e){return this.x+=e.x,this.y+=e.y,this}addScalar(e){return this.x+=e,this.y+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this}subScalar(e){return this.x-=e,this.y-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this}multiply(e){return this.x*=e.x,this.y*=e.y,this}multiplyScalar(e){return this.x*=e,this.y*=e,this}divide(e){return this.x/=e.x,this.y/=e.y,this}divideScalar(e){return this.multiplyScalar(1/e)}applyMatrix3(e){let t=this.x,i=this.y,r=e.elements;return this.x=r[0]*t+r[3]*i+r[6],this.y=r[1]*t+r[4]*i+r[7],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this}clamp(e,t){return this.x=ot(this.x,e.x,t.x),this.y=ot(this.y,e.y,t.y),this}clampScalar(e,t){return this.x=ot(this.x,e,t),this.y=ot(this.y,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(ot(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(e){return this.x*e.x+this.y*e.y}cross(e){return this.x*e.y-this.y*e.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(ot(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y;return t*t+i*i}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this}equals(e){return e.x===this.x&&e.y===this.y}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this}rotateAround(e,t){let i=Math.cos(t),r=Math.sin(t),s=this.x-e.x,o=this.y-e.y;return this.x=s*i-o*r+e.x,this.y=s*r+o*i+e.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}},$n=class{constructor(e=0,t=0,i=0,r=1){this.isQuaternion=!0,this._x=e,this._y=t,this._z=i,this._w=r}static slerpFlat(e,t,i,r,s,o,a){let c=i[r+0],l=i[r+1],u=i[r+2],d=i[r+3],f=s[o+0],h=s[o+1],g=s[o+2],E=s[o+3];if(d!==E||c!==f||l!==h||u!==g){let p=c*f+l*h+u*g+d*E;p<0&&(f=-f,h=-h,g=-g,E=-E,p=-p);let m=1-a;if(p<.9995){let x=Math.acos(p),I=Math.sin(x);m=Math.sin(m*x)/I,a=Math.sin(a*x)/I,c=c*m+f*a,l=l*m+h*a,u=u*m+g*a,d=d*m+E*a}else{c=c*m+f*a,l=l*m+h*a,u=u*m+g*a,d=d*m+E*a;let x=1/Math.sqrt(c*c+l*l+u*u+d*d);c*=x,l*=x,u*=x,d*=x}}e[t]=c,e[t+1]=l,e[t+2]=u,e[t+3]=d}static multiplyQuaternionsFlat(e,t,i,r,s,o){let a=i[r],c=i[r+1],l=i[r+2],u=i[r+3],d=s[o],f=s[o+1],h=s[o+2],g=s[o+3];return e[t]=a*g+u*d+c*h-l*f,e[t+1]=c*g+u*f+l*d-a*h,e[t+2]=l*g+u*h+a*f-c*d,e[t+3]=u*g-a*d-c*f-l*h,e}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get w(){return this._w}set w(e){this._w=e,this._onChangeCallback()}set(e,t,i,r){return this._x=e,this._y=t,this._z=i,this._w=r,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(e){return this._x=e.x,this._y=e.y,this._z=e.z,this._w=e.w,this._onChangeCallback(),this}setFromEuler(e,t=!0){let i=e._x,r=e._y,s=e._z,o=e._order,a=Math.cos,c=Math.sin,l=a(i/2),u=a(r/2),d=a(s/2),f=c(i/2),h=c(r/2),g=c(s/2);switch(o){case"XYZ":this._x=f*u*d+l*h*g,this._y=l*h*d-f*u*g,this._z=l*u*g+f*h*d,this._w=l*u*d-f*h*g;break;case"YXZ":this._x=f*u*d+l*h*g,this._y=l*h*d-f*u*g,this._z=l*u*g-f*h*d,this._w=l*u*d+f*h*g;break;case"ZXY":this._x=f*u*d-l*h*g,this._y=l*h*d+f*u*g,this._z=l*u*g+f*h*d,this._w=l*u*d-f*h*g;break;case"ZYX":this._x=f*u*d-l*h*g,this._y=l*h*d+f*u*g,this._z=l*u*g-f*h*d,this._w=l*u*d+f*h*g;break;case"YZX":this._x=f*u*d+l*h*g,this._y=l*h*d+f*u*g,this._z=l*u*g-f*h*d,this._w=l*u*d-f*h*g;break;case"XZY":this._x=f*u*d-l*h*g,this._y=l*h*d-f*u*g,this._z=l*u*g+f*h*d,this._w=l*u*d+f*h*g;break;default:ke("Quaternion: .setFromEuler() encountered an unknown order: "+o)}return t===!0&&this._onChangeCallback(),this}setFromAxisAngle(e,t){let i=t/2,r=Math.sin(i);return this._x=e.x*r,this._y=e.y*r,this._z=e.z*r,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(e){let t=e.elements,i=t[0],r=t[4],s=t[8],o=t[1],a=t[5],c=t[9],l=t[2],u=t[6],d=t[10],f=i+a+d;if(f>0){let h=.5/Math.sqrt(f+1);this._w=.25/h,this._x=(u-c)*h,this._y=(s-l)*h,this._z=(o-r)*h}else if(i>a&&i>d){let h=2*Math.sqrt(1+i-a-d);this._w=(u-c)/h,this._x=.25*h,this._y=(r+o)/h,this._z=(s+l)/h}else if(a>d){let h=2*Math.sqrt(1+a-i-d);this._w=(s-l)/h,this._x=(r+o)/h,this._y=.25*h,this._z=(c+u)/h}else{let h=2*Math.sqrt(1+d-i-a);this._w=(o-r)/h,this._x=(s+l)/h,this._y=(c+u)/h,this._z=.25*h}return this._onChangeCallback(),this}setFromUnitVectors(e,t){let i=e.dot(t)+1;return i<1e-8?(i=0,Math.abs(e.x)>Math.abs(e.z)?(this._x=-e.y,this._y=e.x,this._z=0,this._w=i):(this._x=0,this._y=-e.z,this._z=e.y,this._w=i)):(this._x=e.y*t.z-e.z*t.y,this._y=e.z*t.x-e.x*t.z,this._z=e.x*t.y-e.y*t.x,this._w=i),this.normalize()}angleTo(e){return 2*Math.acos(Math.abs(ot(this.dot(e),-1,1)))}rotateTowards(e,t){let i=this.angleTo(e);if(i===0)return this;let r=Math.min(1,t/i);return this.slerp(e,r),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(e){return this._x*e._x+this._y*e._y+this._z*e._z+this._w*e._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let e=this.length();return e===0?(this._x=0,this._y=0,this._z=0,this._w=1):(e=1/e,this._x=this._x*e,this._y=this._y*e,this._z=this._z*e,this._w=this._w*e),this._onChangeCallback(),this}multiply(e){return this.multiplyQuaternions(this,e)}premultiply(e){return this.multiplyQuaternions(e,this)}multiplyQuaternions(e,t){let i=e._x,r=e._y,s=e._z,o=e._w,a=t._x,c=t._y,l=t._z,u=t._w;return this._x=i*u+o*a+r*l-s*c,this._y=r*u+o*c+s*a-i*l,this._z=s*u+o*l+i*c-r*a,this._w=o*u-i*a-r*c-s*l,this._onChangeCallback(),this}slerp(e,t){let i=e._x,r=e._y,s=e._z,o=e._w,a=this.dot(e);a<0&&(i=-i,r=-r,s=-s,o=-o,a=-a);let c=1-t;if(a<.9995){let l=Math.acos(a),u=Math.sin(l);c=Math.sin(c*l)/u,t=Math.sin(t*l)/u,this._x=this._x*c+i*t,this._y=this._y*c+r*t,this._z=this._z*c+s*t,this._w=this._w*c+o*t,this._onChangeCallback()}else this._x=this._x*c+i*t,this._y=this._y*c+r*t,this._z=this._z*c+s*t,this._w=this._w*c+o*t,this.normalize();return this}slerpQuaternions(e,t,i){return this.copy(e).slerp(t,i)}random(){let e=2*Math.PI*Math.random(),t=2*Math.PI*Math.random(),i=Math.random(),r=Math.sqrt(1-i),s=Math.sqrt(i);return this.set(r*Math.sin(e),r*Math.cos(e),s*Math.sin(t),s*Math.cos(t))}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._w===this._w}fromArray(e,t=0){return this._x=e[t],this._y=e[t+1],this._z=e[t+2],this._w=e[t+3],this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._w,e}fromBufferAttribute(e,t){return this._x=e.getX(t),this._y=e.getY(t),this._z=e.getZ(t),this._w=e.getW(t),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},F=class{static{this.prototype.isVector3=!0}constructor(e=0,t=0,i=0){this.x=e,this.y=t,this.z=i}set(e,t,i){return i===void 0&&(i=this.z),this.x=e,this.y=t,this.z=i,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;default:throw new Error("THREE.Vector3: index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("THREE.Vector3: index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this}multiplyVectors(e,t){return this.x=e.x*t.x,this.y=e.y*t.y,this.z=e.z*t.z,this}applyEuler(e){return this.applyQuaternion(ab.setFromEuler(e))}applyAxisAngle(e,t){return this.applyQuaternion(ab.setFromAxisAngle(e,t))}applyMatrix3(e){let t=this.x,i=this.y,r=this.z,s=e.elements;return this.x=s[0]*t+s[3]*i+s[6]*r,this.y=s[1]*t+s[4]*i+s[7]*r,this.z=s[2]*t+s[5]*i+s[8]*r,this}applyNormalMatrix(e){return this.applyMatrix3(e).normalize()}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,s=e.elements,o=1/(s[3]*t+s[7]*i+s[11]*r+s[15]);return this.x=(s[0]*t+s[4]*i+s[8]*r+s[12])*o,this.y=(s[1]*t+s[5]*i+s[9]*r+s[13])*o,this.z=(s[2]*t+s[6]*i+s[10]*r+s[14])*o,this}applyQuaternion(e){let t=this.x,i=this.y,r=this.z,s=e.x,o=e.y,a=e.z,c=e.w,l=2*(o*r-a*i),u=2*(a*t-s*r),d=2*(s*i-o*t);return this.x=t+c*l+o*d-a*u,this.y=i+c*u+a*l-s*d,this.z=r+c*d+s*u-o*l,this}project(e){return this.applyMatrix4(e.matrixWorldInverse).applyMatrix4(e.projectionMatrix)}unproject(e){return this.applyMatrix4(e.projectionMatrixInverse).applyMatrix4(e.matrixWorld)}transformDirection(e){let t=this.x,i=this.y,r=this.z,s=e.elements;return this.x=s[0]*t+s[4]*i+s[8]*r,this.y=s[1]*t+s[5]*i+s[9]*r,this.z=s[2]*t+s[6]*i+s[10]*r,this.normalize()}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this}divideScalar(e){return this.multiplyScalar(1/e)}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this}clamp(e,t){return this.x=ot(this.x,e.x,t.x),this.y=ot(this.y,e.y,t.y),this.z=ot(this.z,e.z,t.z),this}clampScalar(e,t){return this.x=ot(this.x,e,t),this.y=ot(this.y,e,t),this.z=ot(this.z,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(ot(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this}cross(e){return this.crossVectors(this,e)}crossVectors(e,t){let i=e.x,r=e.y,s=e.z,o=t.x,a=t.y,c=t.z;return this.x=r*c-s*a,this.y=s*o-i*c,this.z=i*a-r*o,this}projectOnVector(e){let t=e.lengthSq();if(t===0)return this.set(0,0,0);let i=e.dot(this)/t;return this.copy(e).multiplyScalar(i)}projectOnPlane(e){return tv.copy(this).projectOnVector(e),this.sub(tv)}reflect(e){return this.sub(tv.copy(e).multiplyScalar(2*this.dot(e)))}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(ot(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y,r=this.z-e.z;return t*t+i*i+r*r}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)+Math.abs(this.z-e.z)}setFromSpherical(e){return this.setFromSphericalCoords(e.radius,e.phi,e.theta)}setFromSphericalCoords(e,t,i){let r=Math.sin(t)*e;return this.x=r*Math.sin(i),this.y=Math.cos(t)*e,this.z=r*Math.cos(i),this}setFromCylindrical(e){return this.setFromCylindricalCoords(e.radius,e.theta,e.y)}setFromCylindricalCoords(e,t,i){return this.x=e*Math.sin(t),this.y=i,this.z=e*Math.cos(t),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this}setFromMatrixScale(e){let t=this.setFromMatrixColumn(e,0).length(),i=this.setFromMatrixColumn(e,1).length(),r=this.setFromMatrixColumn(e,2).length();return this.x=t,this.y=i,this.z=r,this}setFromMatrixColumn(e,t){return this.fromArray(e.elements,t*4)}setFromMatrix3Column(e,t){return this.fromArray(e.elements,t*3)}setFromEuler(e){return this.x=e._x,this.y=e._y,this.z=e._z,this}setFromColor(e){return this.x=e.r,this.y=e.g,this.z=e.b,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let e=Math.random()*Math.PI*2,t=Math.random()*2-1,i=Math.sqrt(1-t*t);return this.x=i*Math.cos(e),this.y=t,this.z=i*Math.sin(e),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}},tv=new F,ab=new $n,Ve=class{static{this.prototype.isMatrix3=!0}constructor(e,t,i,r,s,o,a,c,l){this.elements=[1,0,0,0,1,0,0,0,1],e!==void 0&&this.set(e,t,i,r,s,o,a,c,l)}set(e,t,i,r,s,o,a,c,l){let u=this.elements;return u[0]=e,u[1]=r,u[2]=a,u[3]=t,u[4]=s,u[5]=c,u[6]=i,u[7]=o,u[8]=l,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],this}extractBasis(e,t,i){return e.setFromMatrix3Column(this,0),t.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(e){let t=e.elements;return this.set(t[0],t[4],t[8],t[1],t[5],t[9],t[2],t[6],t[10]),this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,s=this.elements,o=i[0],a=i[3],c=i[6],l=i[1],u=i[4],d=i[7],f=i[2],h=i[5],g=i[8],E=r[0],p=r[3],m=r[6],x=r[1],I=r[4],M=r[7],D=r[2],T=r[5],y=r[8];return s[0]=o*E+a*x+c*D,s[3]=o*p+a*I+c*T,s[6]=o*m+a*M+c*y,s[1]=l*E+u*x+d*D,s[4]=l*p+u*I+d*T,s[7]=l*m+u*M+d*y,s[2]=f*E+h*x+g*D,s[5]=f*p+h*I+g*T,s[8]=f*m+h*M+g*y,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[3]*=e,t[6]*=e,t[1]*=e,t[4]*=e,t[7]*=e,t[2]*=e,t[5]*=e,t[8]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[1],r=e[2],s=e[3],o=e[4],a=e[5],c=e[6],l=e[7],u=e[8];return t*o*u-t*a*l-i*s*u+i*a*c+r*s*l-r*o*c}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],s=e[3],o=e[4],a=e[5],c=e[6],l=e[7],u=e[8],d=u*o-a*l,f=a*c-u*s,h=l*s-o*c,g=t*d+i*f+r*h;if(g===0)return this.set(0,0,0,0,0,0,0,0,0);let E=1/g;return e[0]=d*E,e[1]=(r*l-u*i)*E,e[2]=(a*i-r*o)*E,e[3]=f*E,e[4]=(u*t-r*c)*E,e[5]=(r*s-a*t)*E,e[6]=h*E,e[7]=(i*c-l*t)*E,e[8]=(o*t-i*s)*E,this}transpose(){let e,t=this.elements;return e=t[1],t[1]=t[3],t[3]=e,e=t[2],t[2]=t[6],t[6]=e,e=t[5],t[5]=t[7],t[7]=e,this}getNormalMatrix(e){return this.setFromMatrix4(e).invert().transpose()}transposeIntoArray(e){let t=this.elements;return e[0]=t[0],e[1]=t[3],e[2]=t[6],e[3]=t[1],e[4]=t[4],e[5]=t[7],e[6]=t[2],e[7]=t[5],e[8]=t[8],this}setUvTransform(e,t,i,r,s,o,a){let c=Math.cos(s),l=Math.sin(s);return this.set(i*c,i*l,-i*(c*o+l*a)+o+e,-r*l,r*c,-r*(-l*o+c*a)+a+t,0,0,1),this}scale(e,t){return ll("Matrix3: .scale() is deprecated. Use .makeScale() instead."),this.premultiply(nv.makeScale(e,t)),this}rotate(e){return ll("Matrix3: .rotate() is deprecated. Use .makeRotation() instead."),this.premultiply(nv.makeRotation(-e)),this}translate(e,t){return ll("Matrix3: .translate() is deprecated. Use .makeTranslation() instead."),this.premultiply(nv.makeTranslation(e,t)),this}makeTranslation(e,t){return e.isVector2?this.set(1,0,e.x,0,1,e.y,0,0,1):this.set(1,0,e,0,1,t,0,0,1),this}makeRotation(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,i,t,0,0,0,1),this}makeScale(e,t){return this.set(e,0,0,0,t,0,0,0,1),this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<9;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<9;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e}clone(){return new this.constructor().fromArray(this.elements)}},nv=new Ve,cb=new Ve().set(.4123908,.3575843,.1804808,.212639,.7151687,.0721923,.0193308,.1191948,.9505322),lb=new Ve().set(3.2409699,-1.5373832,-.4986108,-.9692436,1.8759675,.0415551,.0556301,-.203977,1.0569715);function aO(){let n={enabled:!0,workingColorSpace:hl,spaces:{},convert:function(r,s,o){return this.enabled===!1||s===o||!s||!o||(this.spaces[s].transfer===_t&&(r.r=wr(r.r),r.g=wr(r.g),r.b=wr(r.b)),this.spaces[s].primaries!==this.spaces[o].primaries&&(r.applyMatrix3(this.spaces[s].toXYZ),r.applyMatrix3(this.spaces[o].fromXYZ)),this.spaces[o].transfer===_t&&(r.r=Aa(r.r),r.g=Aa(r.g),r.b=Aa(r.b))),r},workingToColorSpace:function(r,s){return this.convert(r,this.workingColorSpace,s)},colorSpaceToWorking:function(r,s){return this.convert(r,s,this.workingColorSpace)},getPrimaries:function(r){return this.spaces[r].primaries},getTransfer:function(r){return r===Rr?pl:this.spaces[r].transfer},getToneMappingMode:function(r){return this.spaces[r].outputColorSpaceConfig.toneMappingMode||"standard"},getLuminanceCoefficients:function(r,s=this.workingColorSpace){return r.fromArray(this.spaces[s].luminanceCoefficients)},define:function(r){Object.assign(this.spaces,r)},_getMatrix:function(r,s,o){return r.copy(this.spaces[o].fromXYZ).multiply(this.spaces[s].toXYZ)},_getDrawingBufferColorSpace:function(r){return this.spaces[r].outputColorSpaceConfig.drawingBufferColorSpace},_getUnpackColorSpace:function(r=this.workingColorSpace){return this.spaces[r].workingColorSpaceConfig.unpackColorSpace}},e=[.64,.33,.3,.6,.15,.06],t=[.2126,.7152,.0722],i=[.3127,.329];return n.define({[hl]:{primaries:e,whitePoint:i,transfer:pl,toXYZ:cb,fromXYZ:lb,luminanceCoefficients:t,workingColorSpaceConfig:{unpackColorSpace:sn},outputColorSpaceConfig:{drawingBufferColorSpace:sn}},[sn]:{primaries:e,whitePoint:i,transfer:_t,toXYZ:cb,fromXYZ:lb,luminanceCoefficients:t,outputColorSpaceConfig:{drawingBufferColorSpace:sn}}}),n}var st=aO();function wr(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function Aa(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var ma,ah=class{static getDataURL(e,t="image/png"){if(/^data:/i.test(e.src)||typeof HTMLCanvasElement>"u")return e.src;let i;if(e instanceof HTMLCanvasElement)i=e;else{ma===void 0&&(ma=Oa("canvas")),ma.width=e.width,ma.height=e.height;let r=ma.getContext("2d");e instanceof ImageData?r.putImageData(e,0,0):r.drawImage(e,0,0,e.width,e.height),i=ma}return i.toDataURL(t)}static sRGBToLinear(e){if(typeof HTMLImageElement<"u"&&e instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&e instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&e instanceof ImageBitmap){let t=Oa("canvas");t.width=e.width,t.height=e.height;let i=t.getContext("2d");i.drawImage(e,0,0,e.width,e.height);let r=i.getImageData(0,0,e.width,e.height),s=r.data;for(let o=0;o<s.length;o++)s[o]=wr(s[o]/255)*255;return i.putImageData(r,0,0),t}else if(e.data){let t=e.data.slice(0);for(let i=0;i<t.length;i++)t instanceof Uint8Array||t instanceof Uint8ClampedArray?t[i]=Math.floor(wr(t[i]/255)*255):t[i]=wr(t[i]);return{data:t,width:e.width,height:e.height}}else return ke("ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),e}},cO=0,ka=class{constructor(e=null){this.isTextureSource=!0,Object.defineProperty(this,"id",{value:cO++}),this.uuid=Ya(),this.data=e,this.dataReady=!0,this.version=0}getSize(e){let t=this.data;return typeof HTMLVideoElement<"u"&&t instanceof HTMLVideoElement?e.set(t.videoWidth,t.videoHeight,0):typeof VideoFrame<"u"&&t instanceof VideoFrame?e.set(t.displayWidth,t.displayHeight,0):t!==null?e.set(t.width||0,t.height||0,t.depth||0):e.set(0,0,0),e}set needsUpdate(e){e===!0&&this.version++}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.images[this.uuid]!==void 0)return e.images[this.uuid];let i={uuid:this.uuid,url:""},r=this.data;if(r!==null){let s;if(Array.isArray(r)){s=[];for(let o=0,a=r.length;o<a;o++)r[o].isDataTexture?s.push(iv(r[o].image)):s.push(iv(r[o]))}else s=iv(r);i.url=s}return t||(e.images[this.uuid]=i),i}};function iv(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?ah.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(ke("Texture: Unable to serialize Texture."),{})}var lO=0,rv=new F,an=class n extends tr{constructor(e=n.DEFAULT_IMAGE,t=n.DEFAULT_MAPPING,i=er,r=er,s=On,o=Ir,a=Vi,c=Yn,l=n.DEFAULT_ANISOTROPY,u=Rr){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:lO++}),this.uuid=Ya(),this.name="",this.source=new ka(e),this.mipmaps=[],this.mapping=t,this.channel=0,this.wrapS=i,this.wrapT=r,this.magFilter=s,this.minFilter=o,this.anisotropy=l,this.format=a,this.internalFormat=null,this.type=c,this.offset=new tt(0,0),this.repeat=new tt(1,1),this.center=new tt(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new Ve,this.generateMipmaps=!0,this.mipmapsAutoUpdate=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,this.colorSpace=u,this.userData={},this.updateRanges=[],this.version=0,this.onUpdate=null,this.renderTarget=null,this.isRenderTargetTexture=!1,this.isArrayTexture=!!(e&&e.depth&&e.depth>1),this.pmremVersion=0,this.isPMREMTexture=!1,this.normalized=!1}get width(){return this.source.getSize(rv).x}get height(){return this.source.getSize(rv).y}get depth(){return this.source.getSize(rv).z}get image(){return this.source.data}set image(e){this.source.data=e}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}addUpdateRange(e,t){this.updateRanges.push({start:e,count:t})}clearUpdateRanges(){this.updateRanges.length=0}clone(){return new this.constructor().copy(this)}copy(e){return this.name=e.name,this.source=e.source,this.mipmaps=e.mipmaps.slice(0),this.mapping=e.mapping,this.channel=e.channel,this.wrapS=e.wrapS,this.wrapT=e.wrapT,this.magFilter=e.magFilter,this.minFilter=e.minFilter,this.anisotropy=e.anisotropy,this.format=e.format,this.internalFormat=e.internalFormat,this.type=e.type,this.normalized=e.normalized,this.offset.copy(e.offset),this.repeat.copy(e.repeat),this.center.copy(e.center),this.rotation=e.rotation,this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrix.copy(e.matrix),this.generateMipmaps=e.generateMipmaps,this.mipmapsAutoUpdate=e.mipmapsAutoUpdate,this.premultiplyAlpha=e.premultiplyAlpha,this.flipY=e.flipY,this.unpackAlignment=e.unpackAlignment,this.colorSpace=e.colorSpace,this.renderTarget=e.renderTarget,this.isRenderTargetTexture=e.isRenderTargetTexture,this.isPMREMTexture=e.isPMREMTexture,this.isArrayTexture=e.isArrayTexture,this.userData=JSON.parse(JSON.stringify(e.userData)),this.needsUpdate=!0,this}setValues(e){for(let t in e){let i=e[t];if(i===void 0){ke(`Texture.setValues(): parameter '${t}' has value of undefined.`);continue}let r=this[t];if(r===void 0){ke(`Texture.setValues(): property '${t}' does not exist.`);continue}r&&i&&r.isVector2&&i.isVector2||r&&i&&r.isVector3&&i.isVector3||r&&i&&r.isMatrix3&&i.isMatrix3?r.copy(i):this[t]=i}}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.textures[this.uuid]!==void 0)return e.textures[this.uuid];let i={metadata:{version:4.7,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(e).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,normalized:this.normalized,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,mipmapsAutoUpdate:this.mipmapsAutoUpdate,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(i.userData=this.userData),t||(e.textures[this.uuid]=i),i}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(e){if(this.mapping!==zv)return e;if(e.applyMatrix3(this.matrix),e.x<0||e.x>1)switch(this.wrapS){case Na:e.x=e.x-Math.floor(e.x);break;case er:e.x=e.x<0?0:1;break;case sh:Math.abs(Math.floor(e.x)%2)===1?e.x=Math.ceil(e.x)-e.x:e.x=e.x-Math.floor(e.x);break}if(e.y<0||e.y>1)switch(this.wrapT){case Na:e.y=e.y-Math.floor(e.y);break;case er:e.y=e.y<0?0:1;break;case sh:Math.abs(Math.floor(e.y)%2)===1?e.y=Math.ceil(e.y)-e.y:e.y=e.y-Math.floor(e.y);break}return this.flipY&&(e.y=1-e.y),e}set needsUpdate(e){e===!0&&(this.version++,this.source.needsUpdate=!0)}set needsPMREMUpdate(e){e===!0&&this.pmremVersion++}};an.DEFAULT_IMAGE=null;an.DEFAULT_MAPPING=zv;an.DEFAULT_ANISOTROPY=1;var Lt=class{static{this.prototype.isVector4=!0}constructor(e=0,t=0,i=0,r=1){this.x=e,this.y=t,this.z=i,this.w=r}get width(){return this.z}set width(e){this.z=e}get height(){return this.w}set height(e){this.w=e}set(e,t,i,r){return this.x=e,this.y=t,this.z=i,this.w=r,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this.w=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setW(e){return this.w=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;case 3:this.w=t;break;default:throw new Error("THREE.Vector4: index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("THREE.Vector4: index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this.w=e.w!==void 0?e.w:1,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this.w+=e.w,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this.w+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this.w=e.w+t.w,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this.w+=e.w*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this.w-=e.w,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this.w-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this.w=e.w-t.w,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this.w*=e.w,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this.w*=e,this}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,s=this.w,o=e.elements;return this.x=o[0]*t+o[4]*i+o[8]*r+o[12]*s,this.y=o[1]*t+o[5]*i+o[9]*r+o[13]*s,this.z=o[2]*t+o[6]*i+o[10]*r+o[14]*s,this.w=o[3]*t+o[7]*i+o[11]*r+o[15]*s,this}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this.w/=e.w,this}divideScalar(e){return this.multiplyScalar(1/e)}setAxisAngleFromQuaternion(e){this.w=2*Math.acos(e.w);let t=Math.sqrt(1-e.w*e.w);return t<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=e.x/t,this.y=e.y/t,this.z=e.z/t),this}setAxisAngleFromRotationMatrix(e){let t,i,r,s,c=e.elements,l=c[0],u=c[4],d=c[8],f=c[1],h=c[5],g=c[9],E=c[2],p=c[6],m=c[10];if(Math.abs(u-f)<.01&&Math.abs(d-E)<.01&&Math.abs(g-p)<.01){if(Math.abs(u+f)<.1&&Math.abs(d+E)<.1&&Math.abs(g+p)<.1&&Math.abs(l+h+m-3)<.1)return this.set(1,0,0,0),this;t=Math.PI;let I=(l+1)/2,M=(h+1)/2,D=(m+1)/2,T=(u+f)/4,y=(d+E)/4,S=(g+p)/4;return I>M&&I>D?I<.01?(i=0,r=.707106781,s=.707106781):(i=Math.sqrt(I),r=T/i,s=y/i):M>D?M<.01?(i=.707106781,r=0,s=.707106781):(r=Math.sqrt(M),i=T/r,s=S/r):D<.01?(i=.707106781,r=.707106781,s=0):(s=Math.sqrt(D),i=y/s,r=S/s),this.set(i,r,s,t),this}let x=Math.sqrt((p-g)*(p-g)+(d-E)*(d-E)+(f-u)*(f-u));return Math.abs(x)<.001&&(x=1),this.x=(p-g)/x,this.y=(d-E)/x,this.z=(f-u)/x,this.w=Math.acos((l+h+m-1)/2),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this.w=t[15],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this.w=Math.min(this.w,e.w),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this.w=Math.max(this.w,e.w),this}clamp(e,t){return this.x=ot(this.x,e.x,t.x),this.y=ot(this.y,e.y,t.y),this.z=ot(this.z,e.z,t.z),this.w=ot(this.w,e.w,t.w),this}clampScalar(e,t){return this.x=ot(this.x,e,t),this.y=ot(this.y,e,t),this.z=ot(this.z,e,t),this.w=ot(this.w,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(ot(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z+this.w*e.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this.w+=(e.w-this.w)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this.w=e.w+(t.w-e.w)*i,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z&&e.w===this.w}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this.w=e[t+3],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e[t+3]=this.w,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this.w=e.getW(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}},ch=class extends tr{constructor(e=1,t=1,i={}){super(),i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:On,depthBuffer:!0,stencilBuffer:!1,resolveColorBuffer:!0,resolveDepthBuffer:!0,resolveStencilBuffer:!0,storeMultisampledColorBuffer:!0,storeMultisampledDepthBuffer:!0,storeMultisampledStencilBuffer:!0,depthTexture:null,samples:0,count:1,depth:1,multiview:!1,useArrayDepthTexture:!1},i),this.isRenderTarget=!0,this.width=e,this.height=t,this.depth=i.depth,this.scissor=new Lt(0,0,e,t),this.scissorTest=!1,this.viewport=new Lt(0,0,e,t),this.textures=[];let r=i.count;for(let s=0;s<r;s++)this.textures[s]=new an({width:e,height:t,depth:i.depth}),this.textures[s].isRenderTargetTexture=!0,this.textures[s].renderTarget=this;this._setTextureOptions(i),this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.resolveColorBuffer=i.resolveColorBuffer,this.resolveDepthBuffer=i.resolveDepthBuffer,this.resolveStencilBuffer=i.resolveStencilBuffer,this.storeMultisampledColorBuffer=i.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=i.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=i.storeMultisampledStencilBuffer,this._depthTexture=null,this.depthTexture=i.depthTexture,this.samples=i.samples,this.multiview=i.multiview,this.useArrayDepthTexture=i.useArrayDepthTexture}_setTextureOptions(e={}){let t={minFilter:On,generateMipmaps:!1,flipY:!1,internalFormat:null};e.mapping!==void 0&&(t.mapping=e.mapping),e.wrapS!==void 0&&(t.wrapS=e.wrapS),e.wrapT!==void 0&&(t.wrapT=e.wrapT),e.wrapR!==void 0&&(t.wrapR=e.wrapR),e.magFilter!==void 0&&(t.magFilter=e.magFilter),e.minFilter!==void 0&&(t.minFilter=e.minFilter),e.format!==void 0&&(t.format=e.format),e.type!==void 0&&(t.type=e.type),e.anisotropy!==void 0&&(t.anisotropy=e.anisotropy),e.colorSpace!==void 0&&(t.colorSpace=e.colorSpace),e.flipY!==void 0&&(t.flipY=e.flipY),e.generateMipmaps!==void 0&&(t.generateMipmaps=e.generateMipmaps),e.mipmapsAutoUpdate!==void 0&&(t.mipmapsAutoUpdate=e.mipmapsAutoUpdate),e.internalFormat!==void 0&&(t.internalFormat=e.internalFormat);for(let i=0;i<this.textures.length;i++)this.textures[i].setValues(t)}get texture(){return this.textures[0]}set texture(e){this.textures[0]=e}set depthTexture(e){this._depthTexture!==null&&this._depthTexture.renderTarget===this&&(this._depthTexture.renderTarget=null),e!==null&&e.renderTarget===null&&(e.renderTarget=this),this._depthTexture=e}get depthTexture(){return this._depthTexture}setSize(e,t,i=1){if(this.width!==e||this.height!==t||this.depth!==i){this.width=e,this.height=t,this.depth=i;for(let r=0,s=this.textures.length;r<s;r++)this.textures[r].image.width=e,this.textures[r].image.height=t,this.textures[r].image.depth=i,this.textures[r].isData3DTexture!==!0&&(this.textures[r].isArrayTexture=this.textures[r].image.depth>1);this.dispose()}this.viewport.set(0,0,e,t),this.scissor.set(0,0,e,t)}clone(){return new this.constructor().copy(this)}copy(e){this.width=e.width,this.height=e.height,this.depth=e.depth,this.scissor.copy(e.scissor),this.scissorTest=e.scissorTest,this.viewport.copy(e.viewport),this.textures.length=0;for(let t=0,i=e.textures.length;t<i;t++){this.textures[t]=e.textures[t].clone(),this.textures[t].isRenderTargetTexture=!0,this.textures[t].renderTarget=this;let r=Object.assign({},e.textures[t].image);this.textures[t].source=new ka(r)}if(this.depthBuffer=e.depthBuffer,this.stencilBuffer=e.stencilBuffer,this.resolveColorBuffer=e.resolveColorBuffer,this.resolveDepthBuffer=e.resolveDepthBuffer,this.resolveStencilBuffer=e.resolveStencilBuffer,this.storeMultisampledColorBuffer=e.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=e.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=e.storeMultisampledStencilBuffer,e.depthTexture!==null)if(e.depthTexture.renderTarget===e){let t=e.depthTexture.clone();t.renderTarget=null,this.depthTexture=t}else this.depthTexture=e.depthTexture;else this.depthTexture=null;return this.samples=e.samples,this.multiview=e.multiview,this.useArrayDepthTexture=e.useArrayDepthTexture,this}dispose(){this.dispatchEvent({type:"dispose"})}},ii=class extends ch{constructor(e=1,t=1,i={}){super(e,t,i),this.isWebGLRenderTarget=!0}},ml=class extends an{constructor(e=null,t=1,i=1,r=1){super(null),this.isDataArrayTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=on,this.minFilter=on,this.wrapR=er,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1,this.layerUpdates=new Set}copy(e){return super.copy(e),this.wrapR=e.wrapR,this}addLayerUpdate(e){this.layerUpdates.add(e)}clearLayerUpdates(){this.layerUpdates.clear()}};var lh=class extends an{constructor(e=null,t=1,i=1,r=1){super(null),this.isData3DTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=on,this.minFilter=on,this.wrapR=er,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}copy(e){return super.copy(e),this.wrapR=e.wrapR,this}};var wt=class n{static{this.prototype.isMatrix4=!0}constructor(e,t,i,r,s,o,a,c,l,u,d,f,h,g,E,p){this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],e!==void 0&&this.set(e,t,i,r,s,o,a,c,l,u,d,f,h,g,E,p)}set(e,t,i,r,s,o,a,c,l,u,d,f,h,g,E,p){let m=this.elements;return m[0]=e,m[4]=t,m[8]=i,m[12]=r,m[1]=s,m[5]=o,m[9]=a,m[13]=c,m[2]=l,m[6]=u,m[10]=d,m[14]=f,m[3]=h,m[7]=g,m[11]=E,m[15]=p,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new n().fromArray(this.elements)}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],t[9]=i[9],t[10]=i[10],t[11]=i[11],t[12]=i[12],t[13]=i[13],t[14]=i[14],t[15]=i[15],this}copyPosition(e){let t=this.elements,i=e.elements;return t[12]=i[12],t[13]=i[13],t[14]=i[14],this}setFromMatrix3(e){let t=e.elements;return this.set(t[0],t[3],t[6],0,t[1],t[4],t[7],0,t[2],t[5],t[8],0,0,0,0,1),this}extractBasis(e,t,i){return this.determinantAffine()===0?(e.set(1,0,0),t.set(0,1,0),i.set(0,0,1),this):(e.setFromMatrixColumn(this,0),t.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this)}makeBasis(e,t,i){return this.set(e.x,t.x,i.x,0,e.y,t.y,i.y,0,e.z,t.z,i.z,0,0,0,0,1),this}extractRotation(e){if(e.determinantAffine()===0)return this.identity();let t=this.elements,i=e.elements,r=1/ga.setFromMatrixColumn(e,0).length(),s=1/ga.setFromMatrixColumn(e,1).length(),o=1/ga.setFromMatrixColumn(e,2).length();return t[0]=i[0]*r,t[1]=i[1]*r,t[2]=i[2]*r,t[3]=0,t[4]=i[4]*s,t[5]=i[5]*s,t[6]=i[6]*s,t[7]=0,t[8]=i[8]*o,t[9]=i[9]*o,t[10]=i[10]*o,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromEuler(e){let t=this.elements,i=e.x,r=e.y,s=e.z,o=Math.cos(i),a=Math.sin(i),c=Math.cos(r),l=Math.sin(r),u=Math.cos(s),d=Math.sin(s);if(e.order==="XYZ"){let f=o*u,h=o*d,g=a*u,E=a*d;t[0]=c*u,t[4]=-c*d,t[8]=l,t[1]=h+g*l,t[5]=f-E*l,t[9]=-a*c,t[2]=E-f*l,t[6]=g+h*l,t[10]=o*c}else if(e.order==="YXZ"){let f=c*u,h=c*d,g=l*u,E=l*d;t[0]=f+E*a,t[4]=g*a-h,t[8]=o*l,t[1]=o*d,t[5]=o*u,t[9]=-a,t[2]=h*a-g,t[6]=E+f*a,t[10]=o*c}else if(e.order==="ZXY"){let f=c*u,h=c*d,g=l*u,E=l*d;t[0]=f-E*a,t[4]=-o*d,t[8]=g+h*a,t[1]=h+g*a,t[5]=o*u,t[9]=E-f*a,t[2]=-o*l,t[6]=a,t[10]=o*c}else if(e.order==="ZYX"){let f=o*u,h=o*d,g=a*u,E=a*d;t[0]=c*u,t[4]=g*l-h,t[8]=f*l+E,t[1]=c*d,t[5]=E*l+f,t[9]=h*l-g,t[2]=-l,t[6]=a*c,t[10]=o*c}else if(e.order==="YZX"){let f=o*c,h=o*l,g=a*c,E=a*l;t[0]=c*u,t[4]=E-f*d,t[8]=g*d+h,t[1]=d,t[5]=o*u,t[9]=-a*u,t[2]=-l*u,t[6]=h*d+g,t[10]=f-E*d}else if(e.order==="XZY"){let f=o*c,h=o*l,g=a*c,E=a*l;t[0]=c*u,t[4]=-d,t[8]=l*u,t[1]=f*d+E,t[5]=o*u,t[9]=h*d-g,t[2]=g*d-h,t[6]=a*u,t[10]=E*d+f}return t[3]=0,t[7]=0,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromQuaternion(e){return this.compose(uO,e,dO)}lookAt(e,t,i){let r=this.elements;return ei.subVectors(e,t),ei.lengthSq()===0&&(ei.z=1),ei.normalize(),Zr.crossVectors(i,ei),Zr.lengthSq()===0&&(Math.abs(i.z)===1?ei.x+=1e-4:ei.z+=1e-4,ei.normalize(),Zr.crossVectors(i,ei)),Zr.normalize(),Tf.crossVectors(ei,Zr),r[0]=Zr.x,r[4]=Tf.x,r[8]=ei.x,r[1]=Zr.y,r[5]=Tf.y,r[9]=ei.y,r[2]=Zr.z,r[6]=Tf.z,r[10]=ei.z,this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,s=this.elements,o=i[0],a=i[4],c=i[8],l=i[12],u=i[1],d=i[5],f=i[9],h=i[13],g=i[2],E=i[6],p=i[10],m=i[14],x=i[3],I=i[7],M=i[11],D=i[15],T=r[0],y=r[4],S=r[8],k=r[12],P=r[1],L=r[5],U=r[9],$=r[13],N=r[2],j=r[6],Z=r[10],G=r[14],se=r[3],q=r[7],C=r[11],w=r[15];return s[0]=o*T+a*P+c*N+l*se,s[4]=o*y+a*L+c*j+l*q,s[8]=o*S+a*U+c*Z+l*C,s[12]=o*k+a*$+c*G+l*w,s[1]=u*T+d*P+f*N+h*se,s[5]=u*y+d*L+f*j+h*q,s[9]=u*S+d*U+f*Z+h*C,s[13]=u*k+d*$+f*G+h*w,s[2]=g*T+E*P+p*N+m*se,s[6]=g*y+E*L+p*j+m*q,s[10]=g*S+E*U+p*Z+m*C,s[14]=g*k+E*$+p*G+m*w,s[3]=x*T+I*P+M*N+D*se,s[7]=x*y+I*L+M*j+D*q,s[11]=x*S+I*U+M*Z+D*C,s[15]=x*k+I*$+M*G+D*w,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[4]*=e,t[8]*=e,t[12]*=e,t[1]*=e,t[5]*=e,t[9]*=e,t[13]*=e,t[2]*=e,t[6]*=e,t[10]*=e,t[14]*=e,t[3]*=e,t[7]*=e,t[11]*=e,t[15]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[4],r=e[8],s=e[12],o=e[1],a=e[5],c=e[9],l=e[13],u=e[2],d=e[6],f=e[10],h=e[14],g=e[3],E=e[7],p=e[11],m=e[15],x=c*h-l*f,I=a*h-l*d,M=a*f-c*d,D=o*h-l*u,T=o*f-c*u,y=o*d-a*u;return t*(E*x-p*I+m*M)-i*(g*x-p*D+m*T)+r*(g*I-E*D+m*y)-s*(g*M-E*T+p*y)}determinantAffine(){let e=this.elements,t=e[0],i=e[4],r=e[8],s=e[1],o=e[5],a=e[9],c=e[2],l=e[6],u=e[10];return t*(o*u-a*l)-i*(s*u-a*c)+r*(s*l-o*c)}transpose(){let e=this.elements,t;return t=e[1],e[1]=e[4],e[4]=t,t=e[2],e[2]=e[8],e[8]=t,t=e[6],e[6]=e[9],e[9]=t,t=e[3],e[3]=e[12],e[12]=t,t=e[7],e[7]=e[13],e[13]=t,t=e[11],e[11]=e[14],e[14]=t,this}setPosition(e,t,i){let r=this.elements;return e.isVector3?(r[12]=e.x,r[13]=e.y,r[14]=e.z):(r[12]=e,r[13]=t,r[14]=i),this}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],s=e[3],o=e[4],a=e[5],c=e[6],l=e[7],u=e[8],d=e[9],f=e[10],h=e[11],g=e[12],E=e[13],p=e[14],m=e[15],x=t*a-i*o,I=t*c-r*o,M=t*l-s*o,D=i*c-r*a,T=i*l-s*a,y=r*l-s*c,S=u*E-d*g,k=u*p-f*g,P=u*m-h*g,L=d*p-f*E,U=d*m-h*E,$=f*m-h*p,N=x*$-I*U+M*L+D*P-T*k+y*S;if(N===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let j=1/N;return e[0]=(a*$-c*U+l*L)*j,e[1]=(r*U-i*$-s*L)*j,e[2]=(E*y-p*T+m*D)*j,e[3]=(f*T-d*y-h*D)*j,e[4]=(c*P-o*$-l*k)*j,e[5]=(t*$-r*P+s*k)*j,e[6]=(p*M-g*y-m*I)*j,e[7]=(u*y-f*M+h*I)*j,e[8]=(o*U-a*P+l*S)*j,e[9]=(i*P-t*U-s*S)*j,e[10]=(g*T-E*M+m*x)*j,e[11]=(d*M-u*T-h*x)*j,e[12]=(a*k-o*L-c*S)*j,e[13]=(t*L-i*k+r*S)*j,e[14]=(E*I-g*D-p*x)*j,e[15]=(u*D-d*I+f*x)*j,this}scale(e){let t=this.elements,i=e.x,r=e.y,s=e.z;return t[0]*=i,t[4]*=r,t[8]*=s,t[1]*=i,t[5]*=r,t[9]*=s,t[2]*=i,t[6]*=r,t[10]*=s,t[3]*=i,t[7]*=r,t[11]*=s,this}getMaxScaleOnAxis(){let e=this.elements,t=e[0]*e[0]+e[1]*e[1]+e[2]*e[2],i=e[4]*e[4]+e[5]*e[5]+e[6]*e[6],r=e[8]*e[8]+e[9]*e[9]+e[10]*e[10];return Math.sqrt(Math.max(t,i,r))}makeTranslation(e,t,i){return e.isVector3?this.set(1,0,0,e.x,0,1,0,e.y,0,0,1,e.z,0,0,0,1):this.set(1,0,0,e,0,1,0,t,0,0,1,i,0,0,0,1),this}makeRotationX(e){let t=Math.cos(e),i=Math.sin(e);return this.set(1,0,0,0,0,t,-i,0,0,i,t,0,0,0,0,1),this}makeRotationY(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,0,i,0,0,1,0,0,-i,0,t,0,0,0,0,1),this}makeRotationZ(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,0,i,t,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(e,t){let i=Math.cos(t),r=Math.sin(t),s=1-i,o=e.x,a=e.y,c=e.z,l=s*o,u=s*a;return this.set(l*o+i,l*a-r*c,l*c+r*a,0,l*a+r*c,u*a+i,u*c-r*o,0,l*c-r*a,u*c+r*o,s*c*c+i,0,0,0,0,1),this}makeScale(e,t,i){return this.set(e,0,0,0,0,t,0,0,0,0,i,0,0,0,0,1),this}makeShear(e,t,i,r,s,o){return this.set(1,i,s,0,e,1,o,0,t,r,1,0,0,0,0,1),this}compose(e,t,i){let r=this.elements,s=t._x,o=t._y,a=t._z,c=t._w,l=s+s,u=o+o,d=a+a,f=s*l,h=s*u,g=s*d,E=o*u,p=o*d,m=a*d,x=c*l,I=c*u,M=c*d,D=i.x,T=i.y,y=i.z;return r[0]=(1-(E+m))*D,r[1]=(h+M)*D,r[2]=(g-I)*D,r[3]=0,r[4]=(h-M)*T,r[5]=(1-(f+m))*T,r[6]=(p+x)*T,r[7]=0,r[8]=(g+I)*y,r[9]=(p-x)*y,r[10]=(1-(f+E))*y,r[11]=0,r[12]=e.x,r[13]=e.y,r[14]=e.z,r[15]=1,this}decompose(e,t,i){let r=this.elements;e.x=r[12],e.y=r[13],e.z=r[14];let s=this.determinantAffine();if(s===0)return i.set(1,1,1),t.identity(),this;let o=ga.set(r[0],r[1],r[2]).length(),a=ga.set(r[4],r[5],r[6]).length(),c=ga.set(r[8],r[9],r[10]).length();s<0&&(o=-o),Pi.copy(this);let l=1/o,u=1/a,d=1/c;return Pi.elements[0]*=l,Pi.elements[1]*=l,Pi.elements[2]*=l,Pi.elements[4]*=u,Pi.elements[5]*=u,Pi.elements[6]*=u,Pi.elements[8]*=d,Pi.elements[9]*=d,Pi.elements[10]*=d,t.setFromRotationMatrix(Pi),i.x=o,i.y=a,i.z=c,this}makePerspective(e,t,i,r,s,o,a=gi,c=!1){let l=this.elements,u=2*s/(t-e),d=2*s/(i-r),f=(t+e)/(t-e),h=(i+r)/(i-r),g,E;if(c)g=s/(o-s),E=o*s/(o-s);else if(a===gi)g=-(o+s)/(o-s),E=-2*o*s/(o-s);else if(a===Pa)g=-o/(o-s),E=-o*s/(o-s);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return l[0]=u,l[4]=0,l[8]=f,l[12]=0,l[1]=0,l[5]=d,l[9]=h,l[13]=0,l[2]=0,l[6]=0,l[10]=g,l[14]=E,l[3]=0,l[7]=0,l[11]=-1,l[15]=0,this}makeOrthographic(e,t,i,r,s,o,a=gi,c=!1){let l=this.elements,u=2/(t-e),d=2/(i-r),f=-(t+e)/(t-e),h=-(i+r)/(i-r),g,E;if(c)g=1/(o-s),E=o/(o-s);else if(a===gi)g=-2/(o-s),E=-(o+s)/(o-s);else if(a===Pa)g=-1/(o-s),E=-s/(o-s);else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return l[0]=u,l[4]=0,l[8]=0,l[12]=f,l[1]=0,l[5]=d,l[9]=0,l[13]=h,l[2]=0,l[6]=0,l[10]=g,l[14]=E,l[3]=0,l[7]=0,l[11]=0,l[15]=1,this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<16;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<16;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e[t+9]=i[9],e[t+10]=i[10],e[t+11]=i[11],e[t+12]=i[12],e[t+13]=i[13],e[t+14]=i[14],e[t+15]=i[15],e}},ga=new F,Pi=new wt,uO=new F(0,0,0),dO=new F(1,1,1),Zr=new F,Tf=new F,ei=new F,ub=new wt,db=new $n,yi=class n{constructor(e=0,t=0,i=0,r=n.DEFAULT_ORDER){this.isEuler=!0,this._x=e,this._y=t,this._z=i,this._order=r}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get order(){return this._order}set order(e){this._order=e,this._onChangeCallback()}set(e,t,i,r=this._order){return this._x=e,this._y=t,this._z=i,this._order=r,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(e){return this._x=e._x,this._y=e._y,this._z=e._z,this._order=e._order,this._onChangeCallback(),this}setFromRotationMatrix(e,t=this._order,i=!0){let r=e.elements,s=r[0],o=r[4],a=r[8],c=r[1],l=r[5],u=r[9],d=r[2],f=r[6],h=r[10];switch(t){case"XYZ":this._y=Math.asin(ot(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(-u,h),this._z=Math.atan2(-o,s)):(this._x=Math.atan2(f,l),this._z=0);break;case"YXZ":this._x=Math.asin(-ot(u,-1,1)),Math.abs(u)<.9999999?(this._y=Math.atan2(a,h),this._z=Math.atan2(c,l)):(this._y=Math.atan2(-d,s),this._z=0);break;case"ZXY":this._x=Math.asin(ot(f,-1,1)),Math.abs(f)<.9999999?(this._y=Math.atan2(-d,h),this._z=Math.atan2(-o,l)):(this._y=0,this._z=Math.atan2(c,s));break;case"ZYX":this._y=Math.asin(-ot(d,-1,1)),Math.abs(d)<.9999999?(this._x=Math.atan2(f,h),this._z=Math.atan2(c,s)):(this._x=0,this._z=Math.atan2(-o,l));break;case"YZX":this._z=Math.asin(ot(c,-1,1)),Math.abs(c)<.9999999?(this._x=Math.atan2(-u,l),this._y=Math.atan2(-d,s)):(this._x=0,this._y=Math.atan2(a,h));break;case"XZY":this._z=Math.asin(-ot(o,-1,1)),Math.abs(o)<.9999999?(this._x=Math.atan2(f,l),this._y=Math.atan2(a,s)):(this._x=Math.atan2(-u,h),this._y=0);break;default:ke("Euler: .setFromRotationMatrix() encountered an unknown order: "+t)}return this._order=t,i===!0&&this._onChangeCallback(),this}setFromQuaternion(e,t,i){return ub.makeRotationFromQuaternion(e),this.setFromRotationMatrix(ub,t,i)}setFromVector3(e,t=this._order){return this.set(e.x,e.y,e.z,t)}reorder(e){return db.setFromEuler(this),this.setFromQuaternion(db,e)}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._order===this._order}fromArray(e){return this._x=e[0],this._y=e[1],this._z=e[2],e[3]!==void 0&&(this._order=e[3]),this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._order,e}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}};yi.DEFAULT_ORDER="XYZ";var gl=class{constructor(){this.mask=1}set(e){this.mask=(1<<e|0)>>>0}enable(e){this.mask|=1<<e|0}enableAll(){this.mask=-1}toggle(e){this.mask^=1<<e|0}disable(e){this.mask&=~(1<<e|0)}disableAll(){this.mask=0}test(e){return(this.mask&e.mask)!==0}isEnabled(e){return(this.mask&(1<<e|0))!==0}},fO=0,fb=new F,ya=new $n,Er=new wt,Cf=new F,il=new F,hO=new F,pO=new $n,hb=new F(1,0,0),pb=new F(0,1,0),mb=new F(0,0,1),gb={type:"added"},mO={type:"removed"},va={type:"childadded",child:null},sv={type:"childremoved",child:null},Ht=class n extends tr{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:fO++}),this.uuid=Ya(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let e=new F,t=new yi,i=new $n,r=new F(1,1,1);function s(){i.setFromEuler(t,!1)}function o(){t.setFromQuaternion(i,void 0,!1)}t._onChange(s),i._onChange(o),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:e},rotation:{configurable:!0,enumerable:!0,value:t},quaternion:{configurable:!0,enumerable:!0,value:i},scale:{configurable:!0,enumerable:!0,value:r},modelViewMatrix:{value:new wt},normalMatrix:{value:new Ve}}),this.matrix=new wt,this.matrixWorld=new wt,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new gl,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.customDepthMaterial=void 0,this.customDistanceMaterial=void 0,this.static=!1,this.userData={},this.pivot=null}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(e){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(e),this.matrix.decompose(this.position,this.quaternion,this.scale),this.pivot!==null&&this.position.copy(this.pivot).applyMatrix4(this.matrix).sub(this.pivot)}applyQuaternion(e){return this.quaternion.premultiply(e),this}setRotationFromAxisAngle(e,t){this.quaternion.setFromAxisAngle(e,t)}setRotationFromEuler(e){this.quaternion.setFromEuler(e,!0)}setRotationFromMatrix(e){this.quaternion.setFromRotationMatrix(e)}setRotationFromQuaternion(e){this.quaternion.copy(e)}rotateOnAxis(e,t){return ya.setFromAxisAngle(e,t),this.quaternion.multiply(ya),this}rotateOnWorldAxis(e,t){return ya.setFromAxisAngle(e,t),this.quaternion.premultiply(ya),this}rotateX(e){return this.rotateOnAxis(hb,e)}rotateY(e){return this.rotateOnAxis(pb,e)}rotateZ(e){return this.rotateOnAxis(mb,e)}translateOnAxis(e,t){return fb.copy(e).applyQuaternion(this.quaternion),this.position.add(fb.multiplyScalar(t)),this}translateX(e){return this.translateOnAxis(hb,e)}translateY(e){return this.translateOnAxis(pb,e)}translateZ(e){return this.translateOnAxis(mb,e)}localToWorld(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(this.matrixWorld)}worldToLocal(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(Er.copy(this.matrixWorld).invert())}lookAt(e,t,i){e.isVector3?Cf.copy(e):Cf.set(e,t,i);let r=this.parent;this.updateWorldMatrix(!0,!1),il.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?Er.lookAt(il,Cf,this.up):Er.lookAt(Cf,il,this.up),this.quaternion.setFromRotationMatrix(Er),r&&(Er.extractRotation(r.matrixWorld),ya.setFromRotationMatrix(Er),this.quaternion.premultiply(ya.invert()))}add(e){if(arguments.length>1){for(let t=0;t<arguments.length;t++)this.add(arguments[t]);return this}return e===this?(He("Object3D.add: object can't be added as a child of itself.",e),this):(e&&e.isObject3D?(e.removeFromParent(),e.parent=this,this.children.push(e),e.dispatchEvent(gb),va.child=e,this.dispatchEvent(va),va.child=null):He("Object3D.add: object not an instance of THREE.Object3D.",e),this)}remove(e){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.remove(arguments[i]);return this}let t=this.children.indexOf(e);return t!==-1&&(e.parent=null,this.children.splice(t,1),e.dispatchEvent(mO),sv.child=e,this.dispatchEvent(sv),sv.child=null),this}removeFromParent(){let e=this.parent;return e!==null&&e.remove(this),this}clear(){return this.remove(...this.children)}attach(e){return this.updateWorldMatrix(!0,!1),Er.copy(this.matrixWorld).invert(),e.parent!==null&&(e.parent.updateWorldMatrix(!0,!1),Er.multiply(e.parent.matrixWorld)),e.applyMatrix4(Er),e.removeFromParent(),e.parent=this,this.children.push(e),e.updateWorldMatrix(!1,!0),e.dispatchEvent(gb),va.child=e,this.dispatchEvent(va),va.child=null,this}getObjectById(e){return this.getObjectByProperty("id",e)}getObjectByName(e){return this.getObjectByProperty("name",e)}getObjectByProperty(e,t){if(this[e]===t)return this;for(let i=0,r=this.children.length;i<r;i++){let o=this.children[i].getObjectByProperty(e,t);if(o!==void 0)return o}}getObjectsByProperty(e,t,i=[]){this[e]===t&&i.push(this);let r=this.children;for(let s=0,o=r.length;s<o;s++)r[s].getObjectsByProperty(e,t,i);return i}getWorldPosition(e){return this.updateWorldMatrix(!0,!1),e.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(il,e,hO),e}getWorldScale(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(il,pO,e),e}getWorldDirection(e){this.updateWorldMatrix(!0,!1);let t=this.matrixWorld.elements;return e.set(t[8],t[9],t[10]).normalize()}raycast(){}intersectsFrustum(){return!0}traverse(e){e(this);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].traverse(e)}traverseVisible(e){if(this.visible===!1)return;e(this);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].traverseVisible(e)}traverseAncestors(e){let t=this.parent;t!==null&&(e(t),t.traverseAncestors(e))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale);let e=this.pivot;if(e!==null){let t=e.x,i=e.y,r=e.z,s=this.matrix.elements;s[12]+=t-s[0]*t-s[4]*i-s[8]*r,s[13]+=i-s[1]*t-s[5]*i-s[9]*r,s[14]+=r-s[2]*t-s[6]*i-s[10]*r}this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(e){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||e)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,e=!0);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].updateMatrixWorld(e)}updateWorldMatrix(e,t,i=!1){let r=this.parent;if(e===!0&&r!==null&&r.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||i)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,i=!0),t===!0){let s=this.children;for(let o=0,a=s.length;o<a;o++)s[o].updateWorldMatrix(!1,!0,i)}}toJSON(e){let t=e===void 0||typeof e=="string",i={};t&&(e={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},i.metadata={version:4.7,type:"Object",generator:"Object3D.toJSON"});let r={};r.uuid=this.uuid,r.type=this.type,r.name=this.name,r.castShadow=this.castShadow,r.receiveShadow=this.receiveShadow,r.visible=this.visible,r.frustumCulled=this.frustumCulled,r.renderOrder=this.renderOrder,r.static=this.static,r.matrixAutoUpdate=this.matrixAutoUpdate,Object.keys(this.userData).length>0&&(r.userData=this.userData),r.layers=this.layers.mask,r.matrix=this.matrix.toArray(),r.up=this.up.toArray(),this.pivot!==null&&(r.pivot=this.pivot.toArray()),this.morphTargetDictionary!==void 0&&(r.morphTargetDictionary=Object.assign({},this.morphTargetDictionary)),this.morphTargetInfluences!==void 0&&(r.morphTargetInfluences=this.morphTargetInfluences.slice()),this.isInstancedMesh&&(r.type="InstancedMesh",r.count=this.count,r.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(r.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(r.type="BatchedMesh",r.perObjectFrustumCulled=this.perObjectFrustumCulled,r.sortObjects=this.sortObjects,r.drawRanges=this._drawRanges,r.reservedRanges=this._reservedRanges,r.geometryInfo=this._geometryInfo.map(a=>at(he({},a),{boundingBox:a.boundingBox?a.boundingBox.toJSON():void 0,boundingSphere:a.boundingSphere?a.boundingSphere.toJSON():void 0})),r.instanceInfo=this._instanceInfo.map(a=>he({},a)),r.availableInstanceIds=this._availableInstanceIds.slice(),r.availableGeometryIds=this._availableGeometryIds.slice(),r.nextIndexStart=this._nextIndexStart,r.nextVertexStart=this._nextVertexStart,r.geometryCount=this._geometryCount,r.maxInstanceCount=this._maxInstanceCount,r.maxVertexCount=this._maxVertexCount,r.maxIndexCount=this._maxIndexCount,r.geometryInitialized=this._geometryInitialized,r.matricesTexture=this._matricesTexture.toJSON(e),r.indirectTexture=this._indirectTexture.toJSON(e),this._colorsTexture!==null&&(r.colorsTexture=this._colorsTexture.toJSON(e)),this.boundingSphere!==null&&(r.boundingSphere=this.boundingSphere.toJSON()),this.boundingBox!==null&&(r.boundingBox=this.boundingBox.toJSON()));function s(a,c){return a[c.uuid]===void 0&&(a[c.uuid]=c.toJSON(e)),c.uuid}if(this.isScene)this.background&&(this.background.isColor?r.background=this.background.toJSON():this.background.isTexture&&(r.background=this.background.toJSON(e).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(r.environment=this.environment.toJSON(e).uuid);else if(this.isMesh||this.isLine||this.isPoints){r.geometry=s(e.geometries,this.geometry);let a=this.geometry.parameters;if(a!==void 0&&a.shapes!==void 0){let c=a.shapes;if(Array.isArray(c))for(let l=0,u=c.length;l<u;l++){let d=c[l];s(e.shapes,d)}else s(e.shapes,c)}}if(this.isSkinnedMesh&&(r.bindMode=this.bindMode,r.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(s(e.skeletons,this.skeleton),r.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let a=[];for(let c=0,l=this.material.length;c<l;c++)a.push(s(e.materials,this.material[c]));r.material=a}else r.material=s(e.materials,this.material);if(this.children.length>0){r.children=[];for(let a=0;a<this.children.length;a++)r.children.push(this.children[a].toJSON(e).object)}if(this.animations.length>0){r.animations=[];for(let a=0;a<this.animations.length;a++){let c=this.animations[a];r.animations.push(s(e.animations,c))}}if(t){let a=o(e.geometries),c=o(e.materials),l=o(e.textures),u=o(e.images),d=o(e.shapes),f=o(e.skeletons),h=o(e.animations),g=o(e.nodes);a.length>0&&(i.geometries=a),c.length>0&&(i.materials=c),l.length>0&&(i.textures=l),u.length>0&&(i.images=u),d.length>0&&(i.shapes=d),f.length>0&&(i.skeletons=f),h.length>0&&(i.animations=h),g.length>0&&(i.nodes=g)}return i.object=r,i;function o(a){let c=[];for(let l in a){let u=a[l];delete u.metadata,c.push(u)}return c}}clone(e){return new this.constructor().copy(this,e)}copy(e,t=!0){if(this.name=e.name,this.up.copy(e.up),this.position.copy(e.position),this.rotation.order=e.rotation.order,this.quaternion.copy(e.quaternion),this.scale.copy(e.scale),this.pivot=e.pivot!==null?e.pivot.clone():null,this.matrix.copy(e.matrix),this.matrixWorld.copy(e.matrixWorld),this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrixWorldAutoUpdate=e.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=e.matrixWorldNeedsUpdate,this.layers.mask=e.layers.mask,this.visible=e.visible,this.castShadow=e.castShadow,this.receiveShadow=e.receiveShadow,this.frustumCulled=e.frustumCulled,this.renderOrder=e.renderOrder,this.static=e.static,this.animations=e.animations.slice(),this.userData=JSON.parse(JSON.stringify(e.userData)),t===!0)for(let i=0;i<e.children.length;i++){let r=e.children[i];this.add(r.clone())}return this}dispose(){this.dispatchEvent({type:"dispose"})}};Ht.DEFAULT_UP=new F(0,1,0);Ht.DEFAULT_MATRIX_AUTO_UPDATE=!0;Ht.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0;var Pt=class extends Ht{constructor(){super(),this.isGroup=!0,this.type="Group"}},gO={type:"move"},Ua=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new Pt,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new Pt,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new F,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new F),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new Pt,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new F,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new F,this._grip.eventsEnabled=!1),this._grip}dispatchEvent(e){return this._targetRay!==null&&this._targetRay.dispatchEvent(e),this._grip!==null&&this._grip.dispatchEvent(e),this._hand!==null&&this._hand.dispatchEvent(e),this}connect(e){if(e&&e.hand){let t=this._hand;if(t)for(let i of e.hand.values())this._getHandJoint(t,i)}return this.dispatchEvent({type:"connected",data:e}),this}disconnect(e){return this.dispatchEvent({type:"disconnected",data:e}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(e,t,i){let r=null,s=null,o=null,a=this._targetRay,c=this._grip,l=this._hand;if(e&&t.session.visibilityState!=="visible-blurred"){if(l&&e.hand){o=!0;for(let E of e.hand.values()){let p=t.getJointPose(E,i),m=this._getHandJoint(l,E);p!==null&&(m.matrix.fromArray(p.transform.matrix),m.matrix.decompose(m.position,m.quaternion,m.scale),m.matrixWorldNeedsUpdate=!0,m.jointRadius=p.radius),m.visible=p!==null}let u=l.joints["index-finger-tip"],d=l.joints["thumb-tip"],f=u.position.distanceTo(d.position),h=.02,g=.005;l.inputState.pinching&&f>h+g?(l.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:e.handedness,target:this})):!l.inputState.pinching&&f<=h-g&&(l.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:e.handedness,target:this}))}else c!==null&&e.gripSpace&&(s=t.getPose(e.gripSpace,i),s!==null&&(c.matrix.fromArray(s.transform.matrix),c.matrix.decompose(c.position,c.quaternion,c.scale),c.matrixWorldNeedsUpdate=!0,s.linearVelocity?(c.hasLinearVelocity=!0,c.linearVelocity.copy(s.linearVelocity)):c.hasLinearVelocity=!1,s.angularVelocity?(c.hasAngularVelocity=!0,c.angularVelocity.copy(s.angularVelocity)):c.hasAngularVelocity=!1,c.eventsEnabled&&c.dispatchEvent({type:"gripUpdated",data:e,target:this})));a!==null&&(r=t.getPose(e.targetRaySpace,i),r===null&&s!==null&&(r=s),r!==null&&(a.matrix.fromArray(r.transform.matrix),a.matrix.decompose(a.position,a.quaternion,a.scale),a.matrixWorldNeedsUpdate=!0,r.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(r.linearVelocity)):a.hasLinearVelocity=!1,r.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(r.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(gO)))}return a!==null&&(a.visible=r!==null),c!==null&&(c.visible=s!==null),l!==null&&(l.visible=o!==null),this}_getHandJoint(e,t){if(e.joints[t.jointName]===void 0){let i=new Pt;i.matrixAutoUpdate=!1,i.visible=!1,e.joints[t.jointName]=i,e.add(i)}return e.joints[t.jointName]}},_w={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},Kr={h:0,s:0,l:0},Df={h:0,s:0,l:0};function ov(n,e,t){return t<0&&(t+=1),t>1&&(t-=1),t<1/6?n+(e-n)*6*t:t<1/2?e:t<2/3?n+(e-n)*6*(2/3-t):n}var Xe=class{constructor(e,t,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(e,t,i)}set(e,t,i){if(t===void 0&&i===void 0){let r=e;r&&r.isColor?this.copy(r):typeof r=="number"?this.setHex(r):typeof r=="string"&&this.setStyle(r)}else this.setRGB(e,t,i);return this}setScalar(e){return this.r=e,this.g=e,this.b=e,this}setHex(e,t=sn){return e=Math.floor(e),this.r=(e>>16&255)/255,this.g=(e>>8&255)/255,this.b=(e&255)/255,st.colorSpaceToWorking(this,t),this}setRGB(e,t,i,r=st.workingColorSpace){return this.r=e,this.g=t,this.b=i,st.colorSpaceToWorking(this,r),this}setHSL(e,t,i,r=st.workingColorSpace){if(e=e0(e,1),t=ot(t,0,1),i=ot(i,0,1),t===0)this.r=this.g=this.b=i;else{let s=i<=.5?i*(1+t):i+t-i*t,o=2*i-s;this.r=ov(o,s,e+1/3),this.g=ov(o,s,e),this.b=ov(o,s,e-1/3)}return st.colorSpaceToWorking(this,r),this}setStyle(e,t=sn){function i(s){s!==void 0&&parseFloat(s)<1&&ke("Color: Alpha component of "+e+" will be ignored.")}let r;if(r=/^(\w+)\(([^\)]*)\)/.exec(e)){let s,o=r[1],a=r[2];switch(o){case"rgb":case"rgba":if(s=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(s[4]),this.setRGB(Math.min(255,parseInt(s[1],10))/255,Math.min(255,parseInt(s[2],10))/255,Math.min(255,parseInt(s[3],10))/255,t);if(s=/^\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(s[4]),this.setRGB(Math.min(100,parseFloat(s[1]))/100,Math.min(100,parseFloat(s[2]))/100,Math.min(100,parseFloat(s[3]))/100,t);break;case"hsl":case"hsla":if(s=/^\s*([+-]?(?:\d+(?:\.\d+)?|\.\d+))\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(s[4]),this.setHSL(parseFloat(s[1])/360,parseFloat(s[2])/100,parseFloat(s[3])/100,t);break;default:ke("Color: Unknown color model "+e)}}else if(r=/^\#([A-Fa-f\d]+)$/.exec(e)){let s=r[1],o=s.length;if(o===3)return this.setRGB(parseInt(s.charAt(0),16)/15,parseInt(s.charAt(1),16)/15,parseInt(s.charAt(2),16)/15,t);if(o===6)return this.setHex(parseInt(s,16),t);ke("Color: Invalid hex color "+e)}else if(e&&e.length>0)return this.setColorName(e,t);return this}setColorName(e,t=sn){let i=_w[e.toLowerCase()];return i!==void 0?this.setHex(i,t):ke("Color: Unknown color "+e),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(e){return this.r=e.r,this.g=e.g,this.b=e.b,this}copySRGBToLinear(e){return this.r=wr(e.r),this.g=wr(e.g),this.b=wr(e.b),this}copyLinearToSRGB(e){return this.r=Aa(e.r),this.g=Aa(e.g),this.b=Aa(e.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(e=sn){return st.workingToColorSpace(Mn.copy(this),e),Math.round(ot(Mn.r*255,0,255))*65536+Math.round(ot(Mn.g*255,0,255))*256+Math.round(ot(Mn.b*255,0,255))}getHexString(e=sn){return("000000"+this.getHex(e).toString(16)).slice(-6)}getHSL(e,t=st.workingColorSpace){st.workingToColorSpace(Mn.copy(this),t);let i=Mn.r,r=Mn.g,s=Mn.b,o=Math.max(i,r,s),a=Math.min(i,r,s),c,l,u=(a+o)/2;if(a===o)c=0,l=0;else{let d=o-a;switch(l=u<=.5?d/(o+a):d/(2-o-a),o){case i:c=(r-s)/d+(r<s?6:0);break;case r:c=(s-i)/d+2;break;case s:c=(i-r)/d+4;break}c/=6}return e.h=c,e.s=l,e.l=u,e}getRGB(e,t=st.workingColorSpace){return st.workingToColorSpace(Mn.copy(this),t),e.r=Mn.r,e.g=Mn.g,e.b=Mn.b,e}getStyle(e=sn){st.workingToColorSpace(Mn.copy(this),e);let t=Mn.r,i=Mn.g,r=Mn.b;return e!==sn?`color(${e} ${t.toFixed(3)} ${i.toFixed(3)} ${r.toFixed(3)})`:`rgb(${Math.round(t*255)},${Math.round(i*255)},${Math.round(r*255)})`}offsetHSL(e,t,i){return this.getHSL(Kr),this.setHSL(Kr.h+e,Kr.s+t,Kr.l+i)}add(e){return this.r+=e.r,this.g+=e.g,this.b+=e.b,this}addColors(e,t){return this.r=e.r+t.r,this.g=e.g+t.g,this.b=e.b+t.b,this}addScalar(e){return this.r+=e,this.g+=e,this.b+=e,this}sub(e){return this.r=Math.max(0,this.r-e.r),this.g=Math.max(0,this.g-e.g),this.b=Math.max(0,this.b-e.b),this}multiply(e){return this.r*=e.r,this.g*=e.g,this.b*=e.b,this}multiplyScalar(e){return this.r*=e,this.g*=e,this.b*=e,this}lerp(e,t){return this.r+=(e.r-this.r)*t,this.g+=(e.g-this.g)*t,this.b+=(e.b-this.b)*t,this}lerpColors(e,t,i){return this.r=e.r+(t.r-e.r)*i,this.g=e.g+(t.g-e.g)*i,this.b=e.b+(t.b-e.b)*i,this}lerpHSL(e,t){this.getHSL(Kr),e.getHSL(Df);let i=dl(Kr.h,Df.h,t),r=dl(Kr.s,Df.s,t),s=dl(Kr.l,Df.l,t);return this.setHSL(i,r,s),this}setFromVector3(e){return this.r=e.x,this.g=e.y,this.b=e.z,this}applyMatrix3(e){let t=this.r,i=this.g,r=this.b,s=e.elements;return this.r=s[0]*t+s[3]*i+s[6]*r,this.g=s[1]*t+s[4]*i+s[7]*r,this.b=s[2]*t+s[5]*i+s[8]*r,this}equals(e){return e.r===this.r&&e.g===this.g&&e.b===this.b}fromArray(e,t=0){return this.r=e[t],this.g=e[t+1],this.b=e[t+2],this}toArray(e=[],t=0){return e[t]=this.r,e[t+1]=this.g,e[t+2]=this.b,e}fromBufferAttribute(e,t){return this.r=e.getX(t),this.g=e.getY(t),this.b=e.getZ(t),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},Mn=new Xe;Xe.NAMES=_w;var yl=class n{constructor(e,t=25e-5){this.isFogExp2=!0,this.name="",this.color=new Xe(e),this.density=t}clone(){return new n(this.color,this.density)}toJSON(){return{type:"FogExp2",name:this.name,color:this.color.getHex(),density:this.density}}};var so=class extends Ht{constructor(){super(),this.isScene=!0,this.type="Scene",this.background=null,this.environment=null,this.fog=null,this.backgroundBlurriness=0,this.backgroundIntensity=1,this.backgroundRotation=new yi,this.environmentIntensity=1,this.environmentRotation=new yi,this.overrideMaterial=null,typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}copy(e,t){return super.copy(e,t),this.background=e.background!==null?e.background.clone():null,this.environment=e.environment!==null?e.environment.clone():null,this.fog=e.fog!==null?e.fog.clone():null,this.backgroundBlurriness=e.backgroundBlurriness,this.backgroundIntensity=e.backgroundIntensity,this.backgroundRotation.copy(e.backgroundRotation),this.environmentIntensity=e.environmentIntensity,this.environmentRotation.copy(e.environmentRotation),this.overrideMaterial=e.overrideMaterial!==null?e.overrideMaterial.clone():null,this.matrixAutoUpdate=e.matrixAutoUpdate,this}toJSON(e){let t=super.toJSON(e);return this.fog!==null&&(t.object.fog=this.fog.toJSON()),t.object.backgroundBlurriness=this.backgroundBlurriness,t.object.backgroundIntensity=this.backgroundIntensity,t.object.backgroundRotation=this.backgroundRotation.toArray(),t.object.environmentIntensity=this.environmentIntensity,t.object.environmentRotation=this.environmentRotation.toArray(),t}},Oi=new F,xr=new F,av=new F,Sr=new F,_a=new F,Ea=new F,yb=new F,cv=new F,lv=new F,uv=new F,dv=new Lt,fv=new Lt,hv=new Lt,ts=class n{constructor(e=new F,t=new F,i=new F){this.a=e,this.b=t,this.c=i}static getNormal(e,t,i,r){r.subVectors(i,t),Oi.subVectors(e,t),r.cross(Oi);let s=r.lengthSq();return s>0?r.multiplyScalar(1/Math.sqrt(s)):r.set(0,0,0)}static getBarycoord(e,t,i,r,s){Oi.subVectors(r,t),xr.subVectors(i,t),av.subVectors(e,t);let o=Oi.dot(Oi),a=Oi.dot(xr),c=Oi.dot(av),l=xr.dot(xr),u=xr.dot(av),d=o*l-a*a;if(d===0)return s.set(0,0,0),null;let f=1/d,h=(l*c-a*u)*f,g=(o*u-a*c)*f;return s.set(1-h-g,g,h)}static containsPoint(e,t,i,r){return this.getBarycoord(e,t,i,r,Sr)===null?!1:Sr.x>=0&&Sr.y>=0&&Sr.x+Sr.y<=1}static getInterpolation(e,t,i,r,s,o,a,c){return this.getBarycoord(e,t,i,r,Sr)===null?(c.x=0,c.y=0,"z"in c&&(c.z=0),"w"in c&&(c.w=0),null):(c.setScalar(0),c.addScaledVector(s,Sr.x),c.addScaledVector(o,Sr.y),c.addScaledVector(a,Sr.z),c)}static getInterpolatedAttribute(e,t,i,r,s,o){return dv.setScalar(0),fv.setScalar(0),hv.setScalar(0),dv.fromBufferAttribute(e,t),fv.fromBufferAttribute(e,i),hv.fromBufferAttribute(e,r),o.setScalar(0),o.addScaledVector(dv,s.x),o.addScaledVector(fv,s.y),o.addScaledVector(hv,s.z),o}static isFrontFacing(e,t,i,r){return Oi.subVectors(i,t),xr.subVectors(e,t),Oi.cross(xr).dot(r)<0}set(e,t,i){return this.a.copy(e),this.b.copy(t),this.c.copy(i),this}setFromPointsAndIndices(e,t,i,r){return this.a.copy(e[t]),this.b.copy(e[i]),this.c.copy(e[r]),this}setFromAttributeAndIndices(e,t,i,r){return this.a.fromBufferAttribute(e,t),this.b.fromBufferAttribute(e,i),this.c.fromBufferAttribute(e,r),this}clone(){return new this.constructor().copy(this)}copy(e){return this.a.copy(e.a),this.b.copy(e.b),this.c.copy(e.c),this}getArea(){return Oi.subVectors(this.c,this.b),xr.subVectors(this.a,this.b),Oi.cross(xr).length()*.5}getMidpoint(e){return e.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(e){return n.getNormal(this.a,this.b,this.c,e)}getPlane(e){return e.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(e,t){return n.getBarycoord(e,this.a,this.b,this.c,t)}getInterpolation(e,t,i,r,s){return n.getInterpolation(e,this.a,this.b,this.c,t,i,r,s)}containsPoint(e){return n.containsPoint(e,this.a,this.b,this.c)}isFrontFacing(e){return n.isFrontFacing(this.a,this.b,this.c,e)}intersectsBox(e){return e.intersectsTriangle(this)}closestPointToPoint(e,t){let i=this.a,r=this.b,s=this.c,o,a;_a.subVectors(r,i),Ea.subVectors(s,i),cv.subVectors(e,i);let c=_a.dot(cv),l=Ea.dot(cv);if(c<=0&&l<=0)return t.copy(i);lv.subVectors(e,r);let u=_a.dot(lv),d=Ea.dot(lv);if(u>=0&&d<=u)return t.copy(r);let f=c*d-u*l;if(f<=0&&c>=0&&u<=0&&c-u>0)return o=c/(c-u),t.copy(i).addScaledVector(_a,o);uv.subVectors(e,s);let h=_a.dot(uv),g=Ea.dot(uv);if(g>=0&&h<=g)return t.copy(s);let E=h*l-c*g;if(E<=0&&l>=0&&g<=0)return a=l/(l-g),t.copy(i).addScaledVector(Ea,a);let p=u*g-h*d;if(p<=0&&d-u>=0&&h-g>=0)return yb.subVectors(s,r),a=(d-u)/(d-u+(h-g)),t.copy(r).addScaledVector(yb,a);let m=1/(p+E+f);return o=E*m,a=f*m,t.copy(i).addScaledVector(_a,o).addScaledVector(Ea,a)}equals(e){return e.a.equals(this.a)&&e.b.equals(this.b)&&e.c.equals(this.c)}},ki=class{constructor(e=new F(1/0,1/0,1/0),t=new F(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=e,this.max=t}set(e,t){return this.min.copy(e),this.max.copy(t),this}setFromArray(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t+=3)this.expandByPoint(Li.fromArray(e,t));return this}setFromBufferAttribute(e){this.makeEmpty();for(let t=0,i=e.count;t<i;t++)this.expandByPoint(Li.fromBufferAttribute(e,t));return this}setFromPoints(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t++)this.expandByPoint(e[t]);return this}setFromCenterAndSize(e,t){let i=Li.copy(t).multiplyScalar(.5);return this.min.copy(e).sub(i),this.max.copy(e).add(i),this}setFromObject(e,t=!1){return this.makeEmpty(),this.expandByObject(e,t)}clone(){return new this.constructor().copy(this)}copy(e){return this.min.copy(e.min),this.max.copy(e.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(e){return this.isEmpty()?e.set(0,0,0):e.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(e){return this.isEmpty()?e.set(0,0,0):e.subVectors(this.max,this.min)}expandByPoint(e){return this.min.min(e),this.max.max(e),this}expandByVector(e){return this.min.sub(e),this.max.add(e),this}expandByScalar(e){return this.min.addScalar(-e),this.max.addScalar(e),this}expandByObject(e,t=!1){e.updateWorldMatrix(!1,!1);let i=e.geometry;if(i!==void 0){let s=i.getAttribute("position");if(t===!0&&s!==void 0&&e.isInstancedMesh!==!0&&e.isBatchedMesh!==!0)for(let o=0,a=s.count;o<a;o++)e.isMesh===!0?e.getVertexPosition(o,Li):Li.fromBufferAttribute(s,o),Li.applyMatrix4(e.matrixWorld),this.expandByPoint(Li);else e.boundingBox!==void 0?(e.boundingBox===null&&e.computeBoundingBox(),If.copy(e.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),If.copy(i.boundingBox)),If.applyMatrix4(e.matrixWorld),this.union(If)}let r=e.children;for(let s=0,o=r.length;s<o;s++)this.expandByObject(r[s],t);return this}containsPoint(e){return e.x>=this.min.x&&e.x<=this.max.x&&e.y>=this.min.y&&e.y<=this.max.y&&e.z>=this.min.z&&e.z<=this.max.z}containsBox(e){return this.min.x<=e.min.x&&e.max.x<=this.max.x&&this.min.y<=e.min.y&&e.max.y<=this.max.y&&this.min.z<=e.min.z&&e.max.z<=this.max.z}getParameter(e,t){return t.set((e.x-this.min.x)/(this.max.x-this.min.x),(e.y-this.min.y)/(this.max.y-this.min.y),(e.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(e){return e.max.x>=this.min.x&&e.min.x<=this.max.x&&e.max.y>=this.min.y&&e.min.y<=this.max.y&&e.max.z>=this.min.z&&e.min.z<=this.max.z}intersectsSphere(e){return this.clampPoint(e.center,Li),Li.distanceToSquared(e.center)<=e.radius*e.radius}intersectsPlane(e){let t,i;return e.normal.x>0?(t=e.normal.x*this.min.x,i=e.normal.x*this.max.x):(t=e.normal.x*this.max.x,i=e.normal.x*this.min.x),e.normal.y>0?(t+=e.normal.y*this.min.y,i+=e.normal.y*this.max.y):(t+=e.normal.y*this.max.y,i+=e.normal.y*this.min.y),e.normal.z>0?(t+=e.normal.z*this.min.z,i+=e.normal.z*this.max.z):(t+=e.normal.z*this.max.z,i+=e.normal.z*this.min.z),t<=-e.constant&&i>=-e.constant}intersectsTriangle(e){if(this.isEmpty())return!1;this.getCenter(rl),Af.subVectors(this.max,rl),xa.subVectors(e.a,rl),Sa.subVectors(e.b,rl),Ma.subVectors(e.c,rl),Jr.subVectors(Sa,xa),Qr.subVectors(Ma,Sa),to.subVectors(xa,Ma);let t=[0,-Jr.z,Jr.y,0,-Qr.z,Qr.y,0,-to.z,to.y,Jr.z,0,-Jr.x,Qr.z,0,-Qr.x,to.z,0,-to.x,-Jr.y,Jr.x,0,-Qr.y,Qr.x,0,-to.y,to.x,0];return!pv(t,xa,Sa,Ma,Af)||(t=[1,0,0,0,1,0,0,0,1],!pv(t,xa,Sa,Ma,Af))?!1:(Rf.crossVectors(Jr,Qr),t=[Rf.x,Rf.y,Rf.z],pv(t,xa,Sa,Ma,Af))}clampPoint(e,t){return t.copy(e).clamp(this.min,this.max)}distanceToPoint(e){return this.clampPoint(e,Li).distanceTo(e)}getBoundingSphere(e){return this.isEmpty()?e.makeEmpty():(this.getCenter(e.center),e.radius=this.getSize(Li).length()*.5),e}intersect(e){return this.min.max(e.min),this.max.min(e.max),this.isEmpty()&&this.makeEmpty(),this}union(e){return this.min.min(e.min),this.max.max(e.max),this}applyMatrix4(e){return this.isEmpty()?this:(Mr[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(e),Mr[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(e),Mr[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(e),Mr[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(e),Mr[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(e),Mr[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(e),Mr[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(e),Mr[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(e),this.setFromPoints(Mr),this)}translate(e){return this.min.add(e),this.max.add(e),this}equals(e){return e.min.equals(this.min)&&e.max.equals(this.max)}toJSON(){return{min:this.min.toArray(),max:this.max.toArray()}}fromJSON(e){return this.min.fromArray(e.min),this.max.fromArray(e.max),this}},Mr=[new F,new F,new F,new F,new F,new F,new F,new F],Li=new F,If=new ki,xa=new F,Sa=new F,Ma=new F,Jr=new F,Qr=new F,to=new F,rl=new F,Af=new F,Rf=new F,no=new F;function pv(n,e,t,i,r){for(let s=0,o=n.length-3;s<=o;s+=3){no.fromArray(n,s);let a=r.x*Math.abs(no.x)+r.y*Math.abs(no.y)+r.z*Math.abs(no.z),c=e.dot(no),l=t.dot(no),u=i.dot(no);if(Math.max(-Math.max(c,l,u),Math.min(c,l,u))>a)return!1}return!0}var $t=new F,Nf=new tt,yO=0,ni=class extends tr{constructor(e,t,i=!1){if(super(),Array.isArray(e))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,Object.defineProperty(this,"id",{value:yO++}),this.name="",this.array=e,this.itemSize=t,this.count=e!==void 0?e.length/t:0,this.normalized=i,this.usage=fw,this.updateRanges=[],this.gpuType=_i,this.version=0,this._normalizationScale=e!==void 0?n0(e):void 0}onUploadCallback(){}set needsUpdate(e){e===!0&&this.version++}setUsage(e){return this.usage=e,this}addUpdateRange(e,t){this.updateRanges.push({start:e,count:t})}clearUpdateRanges(){this.updateRanges.length=0}copy(e){return this.name=e.name,this.array=new e.array.constructor(e.array),this.itemSize=e.itemSize,this.count=e.count,this.normalized=e.normalized,this.usage=e.usage,this.gpuType=e.gpuType,this._normalizationScale=e._normalizationScale,this}copyAt(e,t,i){e*=this.itemSize,i*=t.itemSize;for(let r=0,s=this.itemSize;r<s;r++)this.array[e+r]=t.array[i+r];return this}copyArray(e){return this.array.set(e),this}applyMatrix3(e){if(this.itemSize===2)for(let t=0,i=this.count;t<i;t++)Nf.fromBufferAttribute(this,t),Nf.applyMatrix3(e),this.setXY(t,Nf.x,Nf.y);else if(this.itemSize===3)for(let t=0,i=this.count;t<i;t++)$t.fromBufferAttribute(this,t),$t.applyMatrix3(e),this.setXYZ(t,$t.x,$t.y,$t.z);return this}applyMatrix4(e){for(let t=0,i=this.count;t<i;t++)$t.fromBufferAttribute(this,t),$t.applyMatrix4(e),this.setXYZ(t,$t.x,$t.y,$t.z);return this}applyNormalMatrix(e){for(let t=0,i=this.count;t<i;t++)$t.fromBufferAttribute(this,t),$t.applyNormalMatrix(e),this.setXYZ(t,$t.x,$t.y,$t.z);return this}transformDirection(e){for(let t=0,i=this.count;t<i;t++)$t.fromBufferAttribute(this,t),$t.transformDirection(e),this.setXYZ(t,$t.x,$t.y,$t.z);return this}set(e,t=0){return this.array.set(e,t),this}getComponent(e,t){let i=this.array[e*this.itemSize+t];return this.normalized&&(i=this._denormalize(i)),i}setComponent(e,t,i){return this.normalized&&(i=this._normalize(i)),this.array[e*this.itemSize+t]=i,this}getX(e){let t=this.array[e*this.itemSize];return this.normalized&&(t=this._denormalize(t)),t}setX(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize]=t,this}getY(e){let t=this.array[e*this.itemSize+1];return this.normalized&&(t=this._denormalize(t)),t}setY(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize+1]=t,this}getZ(e){let t=this.array[e*this.itemSize+2];return this.normalized&&(t=this._denormalize(t)),t}setZ(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize+2]=t,this}getW(e){let t=this.array[e*this.itemSize+3];return this.normalized&&(t=this._denormalize(t)),t}setW(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize+3]=t,this}setXY(e,t,i){return e*=this.itemSize,this.normalized&&(t=this._normalize(t),i=this._normalize(i)),this.array[e+0]=t,this.array[e+1]=i,this}setXYZ(e,t,i,r){return e*=this.itemSize,this.normalized&&(t=this._normalize(t),i=this._normalize(i),r=this._normalize(r)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this}setXYZW(e,t,i,r,s){return e*=this.itemSize,this.normalized&&(t=this._normalize(t),i=this._normalize(i),r=this._normalize(r),s=this._normalize(s)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this.array[e+3]=s,this}onUpload(e){return this.onUploadCallback=e,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let e={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return e.name=this.name,e.usage=this.usage,e.gpuType=this.gpuType,e}dispose(){this.dispatchEvent({type:"dispose"})}_denormalize(e){let t=this._normalizationScale;return t!==void 0?Math.max(e/t,-1):yw(e,this.array)}_normalize(e){let t=this._normalizationScale;return t!==void 0?Math.round(e*t):vw(e,this.array)}};var vl=class extends ni{constructor(e,t,i){super(new Uint16Array(e),t,i)}};var _l=class extends ni{constructor(e,t,i){super(new Uint32Array(e),t,i)}};var Ot=class extends ni{constructor(e,t,i){super(new Float32Array(e),t,i)}},vO=new ki,sl=new F,mv=new F,Cr=class{constructor(e=new F,t=-1){this.isSphere=!0,this.center=e,this.radius=t}set(e,t){return this.center.copy(e),this.radius=t,this}setFromPoints(e,t){let i=this.center;t!==void 0?i.copy(t):vO.setFromPoints(e).getCenter(i);let r=0;for(let s=0,o=e.length;s<o;s++)r=Math.max(r,i.distanceToSquared(e[s]));return this.radius=Math.sqrt(r),this}copy(e){return this.center.copy(e.center),this.radius=e.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(e){return e.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(e){return e.distanceTo(this.center)-this.radius}intersectsSphere(e){let t=this.radius+e.radius;return e.center.distanceToSquared(this.center)<=t*t}intersectsBox(e){return e.intersectsSphere(this)}intersectsPlane(e){return Math.abs(e.distanceToPoint(this.center))<=this.radius}clampPoint(e,t){let i=this.center.distanceToSquared(e);return t.copy(e),i>this.radius*this.radius&&(t.sub(this.center).normalize(),t.multiplyScalar(this.radius).add(this.center)),t}getBoundingBox(e){return this.isEmpty()?(e.makeEmpty(),e):(e.set(this.center,this.center),e.expandByScalar(this.radius),e)}applyMatrix4(e){return this.center.applyMatrix4(e),this.radius=this.radius*e.getMaxScaleOnAxis(),this}translate(e){return this.center.add(e),this}expandByPoint(e){if(this.isEmpty())return this.center.copy(e),this.radius=0,this;sl.subVectors(e,this.center);let t=sl.lengthSq();if(t>this.radius*this.radius){let i=Math.sqrt(t),r=(i-this.radius)*.5;this.center.addScaledVector(sl,r/i),this.radius+=r}return this}union(e){return e.isEmpty()?this:this.isEmpty()?(this.copy(e),this):(this.center.equals(e.center)===!0?this.radius=Math.max(this.radius,e.radius):(mv.subVectors(e.center,this.center).setLength(e.radius),this.expandByPoint(sl.copy(e.center).add(mv)),this.expandByPoint(sl.copy(e.center).sub(mv))),this)}equals(e){return e.center.equals(this.center)&&e.radius===this.radius}clone(){return new this.constructor().copy(this)}toJSON(){return{radius:this.radius,center:this.center.toArray()}}fromJSON(e){return this.radius=e.radius,this.center.fromArray(e.center),this}},_O=0,mi=new wt,gv=new Ht,ba=new F,ti=new ki,ol=new ki,rn=new F,Ln=class n extends tr{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:_O++}),this.uuid=Ya(),this.name="",this.type="BufferGeometry",this.index=null,this.indirect=null,this.indirectOffset=0,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={},this._transformed=!1}getIndex(){return this.index}setIndex(e){return Array.isArray(e)?this.index=new(jP(e)?_l:vl)(e,1):this.index=e,this}setIndirect(e,t=0){return this.indirect=e,this.indirectOffset=t,this}getIndirect(){return this.indirect}getAttribute(e){return this.attributes[e]}setAttribute(e,t){return this.attributes[e]=t,this}deleteAttribute(e){return delete this.attributes[e],this}hasAttribute(e){return this.attributes[e]!==void 0}addGroup(e,t,i=0){this.groups.push({start:e,count:t,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(e,t){this.drawRange.start=e,this.drawRange.count=t}applyMatrix4(e){let t=this.attributes.position;t!==void 0&&(t.applyMatrix4(e),t.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let s=new Ve().getNormalMatrix(e);i.applyNormalMatrix(s),i.needsUpdate=!0}let r=this.attributes.tangent;return r!==void 0&&(r.transformDirection(e),r.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this._transformed=!0,this}applyQuaternion(e){return mi.makeRotationFromQuaternion(e),this.applyMatrix4(mi),this}rotateX(e){return mi.makeRotationX(e),this.applyMatrix4(mi),this}rotateY(e){return mi.makeRotationY(e),this.applyMatrix4(mi),this}rotateZ(e){return mi.makeRotationZ(e),this.applyMatrix4(mi),this}translate(e,t,i){return mi.makeTranslation(e,t,i),this.applyMatrix4(mi),this}scale(e,t,i){return mi.makeScale(e,t,i),this.applyMatrix4(mi),this}lookAt(e){return gv.lookAt(e),gv.updateMatrix(),this.applyMatrix4(gv.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(ba).negate(),this.translate(ba.x,ba.y,ba.z),this}setFromPoints(e){let t=this.getAttribute("position");if(t===void 0){let i=[];for(let r=0,s=e.length;r<s;r++){let o=e[r];i.push(o.x,o.y,o.z||0)}this.setAttribute("position",new Ot(i,3))}else{let i=Math.min(e.length,t.count);for(let r=0;r<i;r++){let s=e[r];t.setXYZ(r,s.x,s.y,s.z||0)}e.length>t.count&&ke("BufferGeometry: Buffer size too small for points data. Use .dispose() and create a new geometry."),t.needsUpdate=!0}return this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new ki);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){He("BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box.",this),this.boundingBox.set(new F(-1/0,-1/0,-1/0),new F(1/0,1/0,1/0));return}if(e!==void 0){if(this.boundingBox.setFromBufferAttribute(e),t)for(let i=0,r=t.length;i<r;i++){let s=t[i];ti.setFromBufferAttribute(s),this.morphTargetsRelative?(rn.addVectors(this.boundingBox.min,ti.min),this.boundingBox.expandByPoint(rn),rn.addVectors(this.boundingBox.max,ti.max),this.boundingBox.expandByPoint(rn)):(this.boundingBox.expandByPoint(ti.min),this.boundingBox.expandByPoint(ti.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&He('BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new Cr);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){He("BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere.",this),this.boundingSphere.set(new F,1/0);return}if(e){let i=this.boundingSphere.center;if(ti.setFromBufferAttribute(e),t)for(let s=0,o=t.length;s<o;s++){let a=t[s];ol.setFromBufferAttribute(a),this.morphTargetsRelative?(rn.addVectors(ti.min,ol.min),ti.expandByPoint(rn),rn.addVectors(ti.max,ol.max),ti.expandByPoint(rn)):(ti.expandByPoint(ol.min),ti.expandByPoint(ol.max))}ti.getCenter(i);let r=0;for(let s=0,o=e.count;s<o;s++)rn.fromBufferAttribute(e,s),r=Math.max(r,i.distanceToSquared(rn));if(t)for(let s=0,o=t.length;s<o;s++){let a=t[s],c=this.morphTargetsRelative;for(let l=0,u=a.count;l<u;l++)rn.fromBufferAttribute(a,l),c&&(ba.fromBufferAttribute(e,l),rn.add(ba)),r=Math.max(r,i.distanceToSquared(rn))}this.boundingSphere.radius=Math.sqrt(r),isNaN(this.boundingSphere.radius)&&He('BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let e=this.index,t=this.attributes;if(e===null||t.position===void 0||t.normal===void 0||t.uv===void 0){He("BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=t.position,r=t.normal,s=t.uv,o=this.getAttribute("tangent");(o===void 0||o.count!==i.count)&&(o=new ni(new Float32Array(4*i.count),4),this.setAttribute("tangent",o));let a=[],c=[],l=new Uint8Array(i.count);for(let k=0;k<i.count;k++)a[k]=new F,c[k]=new F;let u=new F,d=new F,f=new F,h=new tt,g=new tt,E=new tt,p=new F,m=new F;function x(k,P,L){l[k]=l[P]=l[L]=1,u.fromBufferAttribute(i,k),d.fromBufferAttribute(i,P),f.fromBufferAttribute(i,L),h.fromBufferAttribute(s,k),g.fromBufferAttribute(s,P),E.fromBufferAttribute(s,L),d.sub(u),f.sub(u),g.sub(h),E.sub(h);let U=1/(g.x*E.y-E.x*g.y);isFinite(U)&&(p.copy(d).multiplyScalar(E.y).addScaledVector(f,-g.y).multiplyScalar(U),m.copy(f).multiplyScalar(g.x).addScaledVector(d,-E.x).multiplyScalar(U),a[k].add(p),a[P].add(p),a[L].add(p),c[k].add(m),c[P].add(m),c[L].add(m))}let I=this.groups;I.length===0&&(I=[{start:0,count:e.count}]);for(let k=0,P=I.length;k<P;++k){let L=I[k],U=L.start,$=L.count;for(let N=U,j=U+$;N<j;N+=3)x(e.getX(N+0),e.getX(N+1),e.getX(N+2))}let M=new F,D=new F,T=new F,y=new F;function S(k){T.fromBufferAttribute(r,k),y.copy(T);let P=a[k];M.copy(P),M.sub(T.multiplyScalar(T.dot(P))).normalize(),D.crossVectors(y,P);let U=D.dot(c[k])<0?-1:1;o.setXYZW(k,M.x,M.y,M.z,U)}for(let k=0,P=i.count;k<P;++k)l[k]&&S(k);this._transformed=!0}computeVertexNormals(){let e=this.index,t=this.getAttribute("position");if(t!==void 0){let i=this.getAttribute("normal");if(i===void 0||i.count!==t.count)i=new ni(new Float32Array(t.count*3),3),this.setAttribute("normal",i);else for(let f=0,h=i.count;f<h;f++)i.setXYZ(f,0,0,0);let r=new F,s=new F,o=new F,a=new F,c=new F,l=new F,u=new F,d=new F;if(e)for(let f=0,h=e.count;f<h;f+=3){let g=e.getX(f+0),E=e.getX(f+1),p=e.getX(f+2);r.fromBufferAttribute(t,g),s.fromBufferAttribute(t,E),o.fromBufferAttribute(t,p),u.subVectors(o,s),d.subVectors(r,s),u.cross(d),a.fromBufferAttribute(i,g),c.fromBufferAttribute(i,E),l.fromBufferAttribute(i,p),a.add(u),c.add(u),l.add(u),i.setXYZ(g,a.x,a.y,a.z),i.setXYZ(E,c.x,c.y,c.z),i.setXYZ(p,l.x,l.y,l.z)}else for(let f=0,h=t.count;f<h;f+=3)r.fromBufferAttribute(t,f+0),s.fromBufferAttribute(t,f+1),o.fromBufferAttribute(t,f+2),u.subVectors(o,s),d.subVectors(r,s),u.cross(d),i.setXYZ(f+0,u.x,u.y,u.z),i.setXYZ(f+1,u.x,u.y,u.z),i.setXYZ(f+2,u.x,u.y,u.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let e=this.attributes.normal;for(let t=0,i=e.count;t<i;t++)rn.fromBufferAttribute(e,t),rn.normalize(),e.setXYZ(t,rn.x,rn.y,rn.z)}toNonIndexed(){function e(a,c){let l=a.array,u=a.itemSize,d=a.normalized,f=new l.constructor(c.length*u),h=0,g=0;for(let E=0,p=c.length;E<p;E++){a.isInterleavedBufferAttribute?h=c[E]*a.data.stride+a.offset:h=c[E]*u;for(let m=0;m<u;m++)f[g++]=l[h++]}return new ni(f,u,d)}if(this.index===null)return ke("BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let t=new n,i=this.index.array,r=this.attributes;for(let a in r){let c=r[a],l=e(c,i);t.setAttribute(a,l)}let s=this.morphAttributes;for(let a in s){let c=[],l=s[a];for(let u=0,d=l.length;u<d;u++){let f=l[u],h=e(f,i);c.push(h)}t.morphAttributes[a]=c}t.morphTargetsRelative=this.morphTargetsRelative;let o=this.groups;for(let a=0,c=o.length;a<c;a++){let l=o[a];t.addGroup(l.start,l.count,l.materialIndex)}return t}toJSON(){let e={metadata:{version:4.7,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(e.uuid=this.uuid,e.type=this.parameters!==void 0&&this._transformed===!0?"BufferGeometry":this.type,e.name=this.name,Object.keys(this.userData).length>0&&(e.userData=this.userData),this.parameters!==void 0&&this._transformed!==!0){let c=this.parameters;for(let l in c)c[l]!==void 0&&(e[l]=c[l]);return e}e.data={attributes:{}};let t=this.index;t!==null&&(e.data.index={type:t.array.constructor.name,array:Array.prototype.slice.call(t.array)});let i=this.attributes;for(let c in i){let l=i[c];e.data.attributes[c]=l.toJSON(e.data)}let r={},s=!1;for(let c in this.morphAttributes){let l=this.morphAttributes[c],u=[];for(let d=0,f=l.length;d<f;d++){let h=l[d];u.push(h.toJSON(e.data))}u.length>0&&(r[c]=u,s=!0)}s&&(e.data.morphAttributes=r,e.data.morphTargetsRelative=this.morphTargetsRelative);let o=this.groups;o.length>0&&(e.data.groups=JSON.parse(JSON.stringify(o)));let a=this.boundingSphere;return a!==null&&(e.data.boundingSphere=a.toJSON()),e}clone(){return new this.constructor().copy(this)}copy(e){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let t={};this.name=e.name;let i=e.index;i!==null&&this.setIndex(i.clone());let r=e.attributes;for(let l in r){let u=r[l];this.setAttribute(l,u.clone(t))}let s=e.morphAttributes;for(let l in s){let u=[],d=s[l];for(let f=0,h=d.length;f<h;f++)u.push(d[f].clone(t));this.morphAttributes[l]=u}this.morphTargetsRelative=e.morphTargetsRelative;let o=e.groups;for(let l=0,u=o.length;l<u;l++){let d=o[l];this.addGroup(d.start,d.count,d.materialIndex)}let a=e.boundingBox;a!==null&&(this.boundingBox=a.clone());let c=e.boundingSphere;return c!==null&&(this.boundingSphere=c.clone()),this.drawRange.start=e.drawRange.start,this.drawRange.count=e.drawRange.count,this.userData=e.userData,this._transformed=e._transformed,this}dispose(){this.dispatchEvent({type:"dispose"})}};var yv=new F,EO=new F,xO=new Ve,Fi=class{constructor(e=new F(1,0,0),t=0){this.isPlane=!0,this.normal=e,this.constant=t}set(e,t){return this.normal.copy(e),this.constant=t,this}setComponents(e,t,i,r){return this.normal.set(e,t,i),this.constant=r,this}setFromNormalAndCoplanarPoint(e,t){return this.normal.copy(e),this.constant=-t.dot(this.normal),this}setFromCoplanarPoints(e,t,i){let r=yv.subVectors(i,t).cross(EO.subVectors(e,t)).normalize();return this.setFromNormalAndCoplanarPoint(r,e),this}copy(e){return this.normal.copy(e.normal),this.constant=e.constant,this}normalize(){let e=1/this.normal.length();return this.normal.multiplyScalar(e),this.constant*=e,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(e){return this.normal.dot(e)+this.constant}distanceToSphere(e){return this.distanceToPoint(e.center)-e.radius}projectPoint(e,t){return t.copy(e).addScaledVector(this.normal,-this.distanceToPoint(e))}intersectLine(e,t,i=!0){let r=e.delta(yv),s=this.normal.dot(r);if(s===0)return this.distanceToPoint(e.start)===0?t.copy(e.start):null;let o=-(e.start.dot(this.normal)+this.constant)/s;return i===!0&&(o<0||o>1)?null:t.copy(e.start).addScaledVector(r,o)}intersectsLine(e){let t=this.distanceToPoint(e.start),i=this.distanceToPoint(e.end);return t<0&&i>0||i<0&&t>0}intersectsBox(e){return e.intersectsPlane(this)}intersectsSphere(e){return e.intersectsPlane(this)}coplanarPoint(e){return e.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(e,t){let i=t||xO.getNormalMatrix(e),r=this.coplanarPoint(yv).applyMatrix4(e),s=this.normal.applyMatrix3(i).normalize();return this.constant=-r.dot(s),this}translate(e){return this.constant-=e.dot(this.normal),this}equals(e){return e.normal.equals(this.normal)&&e.constant===this.constant}clone(){return new this.constructor().copy(this)}toJSON(){return{normal:this.normal.toArray(),constant:this.constant}}fromJSON(e){return this.normal.fromArray(e.normal),this.constant=e.constant,this}},SO=0,nr=class extends tr{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:SO++}),this.uuid=Ya(),this.name="",this.type="Material",this.blending=$a,this.side=ls,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=Ov,this.blendDst=Lv,this.blendEquation=lo,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new Xe(0,0,0),this.blendAlpha=0,this.depthFunc=Ra,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=ow,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=Zf,this.stencilZFail=Zf,this.stencilZPass=Zf,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.allowOverride=!0,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(e){this._alphaTest>0!=e>0&&this.version++,this._alphaTest=e}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(e){if(e!==void 0)for(let t in e){let i=e[t];if(i===void 0){ke(`Material: parameter '${t}' has value of undefined.`);continue}let r=this[t];if(r===void 0){ke(`Material: '${t}' is not a property of THREE.${this.type}.`);continue}r&&r.isColor?r.set(i):r&&r.isVector2&&i&&i.isVector2||r&&r.isEuler&&i&&i.isEuler||r&&r.isVector3&&i&&i.isVector3?r.copy(i):this[t]=i}}toJSON(e){let t=e===void 0||typeof e=="string";t&&(e={textures:{},images:{}});let i={metadata:{version:4.7,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,i.blending=this.blending,i.side=this.side,i.shadowSide=this.shadowSide,i.vertexColors=this.vertexColors,i.opacity=this.opacity,i.transparent=this.transparent,i.blendSrc=this.blendSrc,i.blendDst=this.blendDst,i.blendEquation=this.blendEquation,i.blendSrcAlpha=this.blendSrcAlpha,i.blendDstAlpha=this.blendDstAlpha,i.blendEquationAlpha=this.blendEquationAlpha,i.blendColor=this.blendColor.getHex(),i.blendAlpha=this.blendAlpha,i.depthFunc=this.depthFunc,i.depthTest=this.depthTest,i.depthWrite=this.depthWrite,i.colorWrite=this.colorWrite,i.clipIntersection=this.clipIntersection,i.clipShadows=this.clipShadows,i.stencilWriteMask=this.stencilWriteMask,i.stencilFunc=this.stencilFunc,i.stencilRef=this.stencilRef,i.stencilFuncMask=this.stencilFuncMask,i.stencilFail=this.stencilFail,i.stencilZFail=this.stencilZFail,i.stencilZPass=this.stencilZPass,i.stencilWrite=this.stencilWrite,i.polygonOffset=this.polygonOffset,i.polygonOffsetFactor=this.polygonOffsetFactor,i.polygonOffsetUnits=this.polygonOffsetUnits,i.dithering=this.dithering,i.alphaTest=this.alphaTest,i.alphaHash=this.alphaHash,i.alphaToCoverage=this.alphaToCoverage,i.premultipliedAlpha=this.premultipliedAlpha,i.forceSinglePass=this.forceSinglePass,i.allowOverride=this.allowOverride,i.visible=this.visible,i.toneMapped=this.toneMapped,i.name=this.name,this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity!==void 0&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.diffuseRoughness!==void 0&&(i.diffuseRoughness=this.diffuseRoughness),this.diffuseRoughnessMap&&this.diffuseRoughnessMap.isTexture&&(i.diffuseRoughnessMap=this.diffuseRoughnessMap.toJSON(e).uuid),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(e).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(e).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(e).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.sheenColorMap&&this.sheenColorMap.isTexture&&(i.sheenColorMap=this.sheenColorMap.toJSON(e).uuid),this.sheenRoughnessMap&&this.sheenRoughnessMap.isTexture&&(i.sheenRoughnessMap=this.sheenRoughnessMap.toJSON(e).uuid),this.dispersion!==void 0&&(i.dispersion=this.dispersion),this.retroreflectivity!==void 0&&(i.retroreflectivity=this.retroreflectivity),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessMinimum!==void 0&&(i.iridescenceThicknessMinimum=this.iridescenceThicknessMinimum),this.iridescenceThicknessMaximum!==void 0&&(i.iridescenceThicknessMaximum=this.iridescenceThicknessMaximum),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(e).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(e).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(e).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(e).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(e).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(e).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(e).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(e).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(e).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(e).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(e).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(e).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(e).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(e).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(e).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(e).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(e).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(e).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapRotation!==void 0&&(i.envMapRotation=this.envMapRotation.toArray()),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(e).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(e).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(e).uuid),this.attenuationDistance!==void 0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),Array.isArray(this.clippingPlanes)&&this.clippingPlanes.length>0&&(i.clippingPlanes=this.clippingPlanes.map(s=>s.toJSON())),this.rotation!==void 0&&(i.rotation=this.rotation),this.depthPacking!==void 0&&(i.depthPacking=this.depthPacking),this.linewidth!==void 0&&(i.linewidth=this.linewidth),this.linecap!==void 0&&(i.linecap=this.linecap),this.linejoin!==void 0&&(i.linejoin=this.linejoin),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.wireframe!==void 0&&(i.wireframe=this.wireframe),this.wireframeLinewidth!==void 0&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!==void 0&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!==void 0&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading!==void 0&&(i.flatShading=this.flatShading),this.fog!==void 0&&(i.fog=this.fog),Object.keys(this.userData).length>0&&(i.userData=this.userData);function r(s){let o=[];for(let a in s){let c=s[a];delete c.metadata,o.push(c)}return o}if(t){let s=r(e.textures),o=r(e.images);s.length>0&&(i.textures=s),o.length>0&&(i.images=o)}return i}fromJSON(e,t){if(e.uuid!==void 0&&(this.uuid=e.uuid),e.name!==void 0&&(this.name=e.name),e.color!==void 0&&this.color!==void 0&&this.color.setHex(e.color),e.roughness!==void 0&&(this.roughness=e.roughness),e.metalness!==void 0&&(this.metalness=e.metalness),e.sheen!==void 0&&(this.sheen=e.sheen),e.sheenColor!==void 0&&(this.sheenColor=new Xe().setHex(e.sheenColor)),e.sheenRoughness!==void 0&&(this.sheenRoughness=e.sheenRoughness),e.emissive!==void 0&&this.emissive!==void 0&&this.emissive.setHex(e.emissive),e.specular!==void 0&&this.specular!==void 0&&this.specular.setHex(e.specular),e.specularIntensity!==void 0&&(this.specularIntensity=e.specularIntensity),e.specularColor!==void 0&&this.specularColor!==void 0&&this.specularColor.setHex(e.specularColor),e.shininess!==void 0&&(this.shininess=e.shininess),e.clearcoat!==void 0&&(this.clearcoat=e.clearcoat),e.clearcoatRoughness!==void 0&&(this.clearcoatRoughness=e.clearcoatRoughness),e.diffuseRoughness!==void 0&&(this.diffuseRoughness=e.diffuseRoughness),e.dispersion!==void 0&&(this.dispersion=e.dispersion),e.retroreflectivity!==void 0&&(this.retroreflectivity=e.retroreflectivity),e.iridescence!==void 0&&(this.iridescence=e.iridescence),e.iridescenceIOR!==void 0&&(this.iridescenceIOR=e.iridescenceIOR),e.iridescenceThicknessMinimum!==void 0&&(this.iridescenceThicknessMinimum=e.iridescenceThicknessMinimum),e.iridescenceThicknessMaximum!==void 0&&(this.iridescenceThicknessMaximum=e.iridescenceThicknessMaximum),e.iridescenceThicknessRange!==void 0&&(this.iridescenceThicknessMinimum=e.iridescenceThicknessRange[0],this.iridescenceThicknessMaximum=e.iridescenceThicknessRange[1]),e.transmission!==void 0&&(this.transmission=e.transmission),e.thickness!==void 0&&(this.thickness=e.thickness),e.attenuationDistance!==void 0&&(this.attenuationDistance=e.attenuationDistance),e.attenuationColor!==void 0&&this.attenuationColor!==void 0&&this.attenuationColor.setHex(e.attenuationColor),e.anisotropy!==void 0&&(this.anisotropy=e.anisotropy),e.anisotropyRotation!==void 0&&(this.anisotropyRotation=e.anisotropyRotation),e.fog!==void 0&&(this.fog=e.fog),e.flatShading!==void 0&&(this.flatShading=e.flatShading),e.blending!==void 0&&(this.blending=e.blending),e.combine!==void 0&&(this.combine=e.combine),e.side!==void 0&&(this.side=e.side),e.shadowSide!==void 0&&(this.shadowSide=e.shadowSide),e.opacity!==void 0&&(this.opacity=e.opacity),e.transparent!==void 0&&(this.transparent=e.transparent),e.alphaTest!==void 0&&(this.alphaTest=e.alphaTest),e.alphaHash!==void 0&&(this.alphaHash=e.alphaHash),e.depthFunc!==void 0&&(this.depthFunc=e.depthFunc),e.depthTest!==void 0&&(this.depthTest=e.depthTest),e.depthWrite!==void 0&&(this.depthWrite=e.depthWrite),e.colorWrite!==void 0&&(this.colorWrite=e.colorWrite),e.clippingPlanes!==void 0&&(this.clippingPlanes=e.clippingPlanes.map(i=>new Fi().fromJSON(i))),e.clipIntersection!==void 0&&(this.clipIntersection=e.clipIntersection),e.clipShadows!==void 0&&(this.clipShadows=e.clipShadows),e.depthPacking!==void 0&&(this.depthPacking=e.depthPacking),e.blendSrc!==void 0&&(this.blendSrc=e.blendSrc),e.blendDst!==void 0&&(this.blendDst=e.blendDst),e.blendEquation!==void 0&&(this.blendEquation=e.blendEquation),e.blendSrcAlpha!==void 0&&(this.blendSrcAlpha=e.blendSrcAlpha),e.blendDstAlpha!==void 0&&(this.blendDstAlpha=e.blendDstAlpha),e.blendEquationAlpha!==void 0&&(this.blendEquationAlpha=e.blendEquationAlpha),e.blendColor!==void 0&&this.blendColor!==void 0&&this.blendColor.setHex(e.blendColor),e.blendAlpha!==void 0&&(this.blendAlpha=e.blendAlpha),e.stencilWriteMask!==void 0&&(this.stencilWriteMask=e.stencilWriteMask),e.stencilFunc!==void 0&&(this.stencilFunc=e.stencilFunc),e.stencilRef!==void 0&&(this.stencilRef=e.stencilRef),e.stencilFuncMask!==void 0&&(this.stencilFuncMask=e.stencilFuncMask),e.stencilFail!==void 0&&(this.stencilFail=e.stencilFail),e.stencilZFail!==void 0&&(this.stencilZFail=e.stencilZFail),e.stencilZPass!==void 0&&(this.stencilZPass=e.stencilZPass),e.stencilWrite!==void 0&&(this.stencilWrite=e.stencilWrite),e.wireframe!==void 0&&(this.wireframe=e.wireframe),e.wireframeLinewidth!==void 0&&(this.wireframeLinewidth=e.wireframeLinewidth),e.wireframeLinecap!==void 0&&(this.wireframeLinecap=e.wireframeLinecap),e.wireframeLinejoin!==void 0&&(this.wireframeLinejoin=e.wireframeLinejoin),e.rotation!==void 0&&(this.rotation=e.rotation),e.linewidth!==void 0&&(this.linewidth=e.linewidth),e.linecap!==void 0&&(this.linecap=e.linecap),e.linejoin!==void 0&&(this.linejoin=e.linejoin),e.dashSize!==void 0&&(this.dashSize=e.dashSize),e.gapSize!==void 0&&(this.gapSize=e.gapSize),e.scale!==void 0&&(this.scale=e.scale),e.polygonOffset!==void 0&&(this.polygonOffset=e.polygonOffset),e.polygonOffsetFactor!==void 0&&(this.polygonOffsetFactor=e.polygonOffsetFactor),e.polygonOffsetUnits!==void 0&&(this.polygonOffsetUnits=e.polygonOffsetUnits),e.dithering!==void 0&&(this.dithering=e.dithering),e.alphaToCoverage!==void 0&&(this.alphaToCoverage=e.alphaToCoverage),e.premultipliedAlpha!==void 0&&(this.premultipliedAlpha=e.premultipliedAlpha),e.forceSinglePass!==void 0&&(this.forceSinglePass=e.forceSinglePass),e.allowOverride!==void 0&&(this.allowOverride=e.allowOverride),e.visible!==void 0&&(this.visible=e.visible),e.toneMapped!==void 0&&(this.toneMapped=e.toneMapped),e.userData!==void 0&&(this.userData=e.userData),e.vertexColors!==void 0&&(typeof e.vertexColors=="number"?this.vertexColors=e.vertexColors>0:this.vertexColors=e.vertexColors),e.size!==void 0&&(this.size=e.size),e.sizeAttenuation!==void 0&&(this.sizeAttenuation=e.sizeAttenuation),e.map!==void 0&&(this.map=t[e.map]||null),e.matcap!==void 0&&(this.matcap=t[e.matcap]||null),e.alphaMap!==void 0&&(this.alphaMap=t[e.alphaMap]||null),e.bumpMap!==void 0&&(this.bumpMap=t[e.bumpMap]||null),e.bumpScale!==void 0&&(this.bumpScale=e.bumpScale),e.normalMap!==void 0&&(this.normalMap=t[e.normalMap]||null),e.normalMapType!==void 0&&(this.normalMapType=e.normalMapType),e.normalScale!==void 0){let i=e.normalScale;Array.isArray(i)===!1&&(i=[i,i]),this.normalScale=new tt().fromArray(i)}return e.displacementMap!==void 0&&(this.displacementMap=t[e.displacementMap]||null),e.displacementScale!==void 0&&(this.displacementScale=e.displacementScale),e.displacementBias!==void 0&&(this.displacementBias=e.displacementBias),e.roughnessMap!==void 0&&(this.roughnessMap=t[e.roughnessMap]||null),e.metalnessMap!==void 0&&(this.metalnessMap=t[e.metalnessMap]||null),e.emissiveMap!==void 0&&(this.emissiveMap=t[e.emissiveMap]||null),e.emissiveIntensity!==void 0&&(this.emissiveIntensity=e.emissiveIntensity),e.specularMap!==void 0&&(this.specularMap=t[e.specularMap]||null),e.specularIntensityMap!==void 0&&(this.specularIntensityMap=t[e.specularIntensityMap]||null),e.specularColorMap!==void 0&&(this.specularColorMap=t[e.specularColorMap]||null),e.envMap!==void 0&&(this.envMap=t[e.envMap]||null),e.envMapRotation!==void 0&&this.envMapRotation.fromArray(e.envMapRotation),e.envMapIntensity!==void 0&&(this.envMapIntensity=e.envMapIntensity),e.reflectivity!==void 0&&(this.reflectivity=e.reflectivity),e.refractionRatio!==void 0&&(this.refractionRatio=e.refractionRatio),e.lightMap!==void 0&&(this.lightMap=t[e.lightMap]||null),e.lightMapIntensity!==void 0&&(this.lightMapIntensity=e.lightMapIntensity),e.aoMap!==void 0&&(this.aoMap=t[e.aoMap]||null),e.aoMapIntensity!==void 0&&(this.aoMapIntensity=e.aoMapIntensity),e.gradientMap!==void 0&&(this.gradientMap=t[e.gradientMap]||null),e.clearcoatMap!==void 0&&(this.clearcoatMap=t[e.clearcoatMap]||null),e.clearcoatRoughnessMap!==void 0&&(this.clearcoatRoughnessMap=t[e.clearcoatRoughnessMap]||null),e.clearcoatNormalMap!==void 0&&(this.clearcoatNormalMap=t[e.clearcoatNormalMap]||null),e.clearcoatNormalScale!==void 0&&(this.clearcoatNormalScale=new tt().fromArray(e.clearcoatNormalScale)),e.diffuseRoughnessMap!==void 0&&(this.diffuseRoughnessMap=t[e.diffuseRoughnessMap]||null),e.iridescenceMap!==void 0&&(this.iridescenceMap=t[e.iridescenceMap]||null),e.iridescenceThicknessMap!==void 0&&(this.iridescenceThicknessMap=t[e.iridescenceThicknessMap]||null),e.transmissionMap!==void 0&&(this.transmissionMap=t[e.transmissionMap]||null),e.thicknessMap!==void 0&&(this.thicknessMap=t[e.thicknessMap]||null),e.anisotropyMap!==void 0&&(this.anisotropyMap=t[e.anisotropyMap]||null),e.sheenColorMap!==void 0&&(this.sheenColorMap=t[e.sheenColorMap]||null),e.sheenRoughnessMap!==void 0&&(this.sheenRoughnessMap=t[e.sheenRoughnessMap]||null),this}clone(){return new this.constructor().copy(this)}copy(e){this.name=e.name,this.blending=e.blending,this.side=e.side,this.vertexColors=e.vertexColors,this.opacity=e.opacity,this.transparent=e.transparent,this.blendSrc=e.blendSrc,this.blendDst=e.blendDst,this.blendEquation=e.blendEquation,this.blendSrcAlpha=e.blendSrcAlpha,this.blendDstAlpha=e.blendDstAlpha,this.blendEquationAlpha=e.blendEquationAlpha,this.blendColor.copy(e.blendColor),this.blendAlpha=e.blendAlpha,this.depthFunc=e.depthFunc,this.depthTest=e.depthTest,this.depthWrite=e.depthWrite,this.stencilWriteMask=e.stencilWriteMask,this.stencilFunc=e.stencilFunc,this.stencilRef=e.stencilRef,this.stencilFuncMask=e.stencilFuncMask,this.stencilFail=e.stencilFail,this.stencilZFail=e.stencilZFail,this.stencilZPass=e.stencilZPass,this.stencilWrite=e.stencilWrite;let t=e.clippingPlanes,i=null;if(t!==null){let r=t.length;i=new Array(r);for(let s=0;s!==r;++s)i[s]=t[s].clone()}return this.clippingPlanes=i,this.clipIntersection=e.clipIntersection,this.clipShadows=e.clipShadows,this.shadowSide=e.shadowSide,this.colorWrite=e.colorWrite,this.precision=e.precision,this.polygonOffset=e.polygonOffset,this.polygonOffsetFactor=e.polygonOffsetFactor,this.polygonOffsetUnits=e.polygonOffsetUnits,this.dithering=e.dithering,this.alphaTest=e.alphaTest,this.alphaHash=e.alphaHash,this.alphaToCoverage=e.alphaToCoverage,this.premultipliedAlpha=e.premultipliedAlpha,this.forceSinglePass=e.forceSinglePass,this.allowOverride=e.allowOverride,this.visible=e.visible,this.toneMapped=e.toneMapped,this.userData=JSON.parse(JSON.stringify(e.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(e){e===!0&&this.version++}};var br=new F,vv=new F,Pf=new F,Of=new F,El=class{constructor(e=new F,t=new F(0,0,-1)){this.origin=e,this.direction=t}set(e,t){return this.origin.copy(e),this.direction.copy(t),this}copy(e){return this.origin.copy(e.origin),this.direction.copy(e.direction),this}at(e,t){return t.copy(this.origin).addScaledVector(this.direction,e)}lookAt(e){return this.direction.copy(e).sub(this.origin).normalize(),this}recast(e){return this.origin.copy(this.at(e,br)),this}closestPointToPoint(e,t){t.subVectors(e,this.origin);let i=t.dot(this.direction);return i<0?t.copy(this.origin):t.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(e){return Math.sqrt(this.distanceSqToPoint(e))}distanceSqToPoint(e){let t=br.subVectors(e,this.origin).dot(this.direction);return t<0?this.origin.distanceToSquared(e):(br.copy(this.origin).addScaledVector(this.direction,t),br.distanceToSquared(e))}distanceSqToSegment(e,t,i,r){vv.copy(e).add(t).multiplyScalar(.5),Pf.copy(t).sub(e).normalize(),Of.copy(this.origin).sub(vv);let s=e.distanceTo(t)*.5,o=-this.direction.dot(Pf),a=Of.dot(this.direction),c=-Of.dot(Pf),l=Of.lengthSq(),u=Math.abs(1-o*o),d,f,h,g;if(u>0)if(d=o*c-a,f=o*a-c,g=s*u,d>=0)if(f>=-g)if(f<=g){let E=1/u;d*=E,f*=E,h=d*(d+o*f+2*a)+f*(o*d+f+2*c)+l}else f=s,d=Math.max(0,-(o*f+a)),h=-d*d+f*(f+2*c)+l;else f=-s,d=Math.max(0,-(o*f+a)),h=-d*d+f*(f+2*c)+l;else f<=-g?(d=Math.max(0,-(-o*s+a)),f=d>0?-s:Math.min(Math.max(-s,-c),s),h=-d*d+f*(f+2*c)+l):f<=g?(d=0,f=Math.min(Math.max(-s,-c),s),h=f*(f+2*c)+l):(d=Math.max(0,-(o*s+a)),f=d>0?s:Math.min(Math.max(-s,-c),s),h=-d*d+f*(f+2*c)+l);else f=o>0?-s:s,d=Math.max(0,-(o*f+a)),h=-d*d+f*(f+2*c)+l;return i&&i.copy(this.origin).addScaledVector(this.direction,d),r&&r.copy(vv).addScaledVector(Pf,f),h}intersectSphere(e,t){if(e.radius<0)return null;br.subVectors(e.center,this.origin);let i=br.dot(this.direction),r=br.dot(br)-i*i,s=e.radius*e.radius;if(r>s)return null;let o=Math.sqrt(s-r),a=i-o,c=i+o;return c<0?null:a<0?this.at(c,t):this.at(a,t)}intersectsSphere(e){return e.radius<0?!1:this.distanceSqToPoint(e.center)<=e.radius*e.radius}distanceToPlane(e){let t=e.normal.dot(this.direction);if(t===0)return e.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(e.normal)+e.constant)/t;return i>=0?i:null}intersectPlane(e,t){let i=this.distanceToPlane(e);return i===null?null:this.at(i,t)}intersectsPlane(e){let t=e.distanceToPoint(this.origin);return t===0||e.normal.dot(this.direction)*t<0}intersectBox(e,t){let i,r,s,o,a,c,l=1/this.direction.x,u=1/this.direction.y,d=1/this.direction.z,f=this.origin;return l>=0?(i=(e.min.x-f.x)*l,r=(e.max.x-f.x)*l):(i=(e.max.x-f.x)*l,r=(e.min.x-f.x)*l),u>=0?(s=(e.min.y-f.y)*u,o=(e.max.y-f.y)*u):(s=(e.max.y-f.y)*u,o=(e.min.y-f.y)*u),i>o||s>r||((s>i||isNaN(i))&&(i=s),(o<r||isNaN(r))&&(r=o),d>=0?(a=(e.min.z-f.z)*d,c=(e.max.z-f.z)*d):(a=(e.max.z-f.z)*d,c=(e.min.z-f.z)*d),i>c||a>r)||((a>i||i!==i)&&(i=a),(c<r||r!==r)&&(r=c),r<0)?null:this.at(i>=0?i:r,t)}intersectsBox(e){return this.intersectBox(e,br)!==null}intersectTriangle(e,t,i,r,s){let o=this.origin,a=this.direction,c=a.x,l=a.y,u=a.z,d=e.x-o.x,f=e.y-o.y,h=e.z-o.z,g=t.x-o.x,E=t.y-o.y,p=t.z-o.z,m=i.x-o.x,x=i.y-o.y,I=i.z-o.z,M=Math.abs(c),D=Math.abs(l),T=Math.abs(u),y,S,k,P,L,U,$,N,j,Z,G,se;if(M>=D&&M>=T?(k=c,U=d,j=g,se=m,c>=0?(y=l,S=u,P=f,L=h,$=E,N=p,Z=x,G=I):(y=u,S=l,P=h,L=f,$=p,N=E,Z=I,G=x)):D>=T?(k=l,U=f,j=E,se=x,l>=0?(y=u,S=c,P=h,L=d,$=p,N=g,Z=I,G=m):(y=c,S=u,P=d,L=h,$=g,N=p,Z=m,G=I)):(k=u,U=h,j=p,se=I,u>=0?(y=c,S=l,P=d,L=f,$=g,N=E,Z=m,G=x):(y=l,S=c,P=f,L=d,$=E,N=g,Z=x,G=m)),k===0)return null;let q=y/k,C=S/k,w=1/k,ee=P-q*U,le=L-C*U,H=$-q*j,te=N-C*j,ie=Z-q*se,re=G-C*se,ne=ie*te-re*H,be=ee*re-le*ie,$e=H*le-te*ee;if(r){if(ne<0||be<0||$e<0)return null}else if((ne<0||be<0||$e<0)&&(ne>0||be>0||$e>0))return null;let Ee=ne+be+$e;if(Ee===0)return null;let Oe=w*(ne*U+be*j+$e*se);return(Ee>0?Oe<0:Oe>0)?null:this.at(Oe/Ee,s)}applyMatrix4(e){return this.origin.applyMatrix4(e),this.direction.transformDirection(e),this}equals(e){return e.origin.equals(this.origin)&&e.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},ri=class extends nr{constructor(e){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new Xe(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new yi,this.combine=wh,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.specularMap=e.specularMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.combine=e.combine,this.reflectivity=e.reflectivity,this.refractionRatio=e.refractionRatio,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.fog=e.fog,this}},vb=new wt,io=new El,Lf=new Cr,_b=new F,Ff=new F,kf=new F,Uf=new F,_v=new F,Bf=new F,Eb=new F,Hf=new F,lt=class extends Ht{constructor(e=new Ln,t=new ri){super(),this.isMesh=!0,this.type="Mesh",this.geometry=e,this.material=t,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.count=1,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),e.morphTargetInfluences!==void 0?this.morphTargetInfluences=e.morphTargetInfluences.slice():this.morphTargetInfluences=void 0,e.morphTargetDictionary!==void 0?this.morphTargetDictionary=Object.assign({},e.morphTargetDictionary):this.morphTargetDictionary=void 0,this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let r=t[i[0]];if(r!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let s=0,o=r.length;s<o;s++){let a=r[s].name||String(s);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=s}}}}getVertexPosition(e,t){let i=this.geometry,r=i.attributes.position,s=i.morphAttributes.position,o=i.morphTargetsRelative;t.fromBufferAttribute(r,e);let a=this.morphTargetInfluences;if(s&&a){Bf.set(0,0,0);for(let c=0,l=s.length;c<l;c++){let u=a[c],d=s[c];u!==0&&(_v.fromBufferAttribute(d,e),o?Bf.addScaledVector(_v,u):Bf.addScaledVector(_v.sub(t),u))}t.add(Bf)}return t}intersectsFrustum(e){return e.intersectsObject(this)}raycast(e,t){let i=this.geometry,r=this.material,s=this.matrixWorld;r!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),Lf.copy(i.boundingSphere),Lf.applyMatrix4(s),io.copy(e.ray).recast(e.near),!(Lf.containsPoint(io.origin)===!1&&(io.intersectSphere(Lf,_b)===null||io.origin.distanceToSquared(_b)>(e.far-e.near)**2))&&(vb.copy(s).invert(),io.copy(e.ray).applyMatrix4(vb),!(i.boundingBox!==null&&io.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(e,t,io)))}_computeIntersections(e,t,i){let r,s=this.geometry,o=this.material,a=s.index,c=s.attributes.position,l=s.attributes.uv,u=s.attributes.uv1,d=s.attributes.normal,f=s.groups,h=s.drawRange;if(a!==null)if(Array.isArray(o))for(let g=0,E=f.length;g<E;g++){let p=f[g],m=o[p.materialIndex],x=Math.max(p.start,h.start),I=Math.min(a.count,Math.min(p.start+p.count,h.start+h.count));for(let M=x,D=I;M<D;M+=3){let T=a.getX(M),y=a.getX(M+1),S=a.getX(M+2);r=Vf(this,m,e,i,l,u,d,T,y,S),r&&(r.faceIndex=Math.floor(M/3),r.face.materialIndex=p.materialIndex,t.push(r))}}else{let g=Math.max(0,h.start),E=Math.min(a.count,h.start+h.count);for(let p=g,m=E;p<m;p+=3){let x=a.getX(p),I=a.getX(p+1),M=a.getX(p+2);r=Vf(this,o,e,i,l,u,d,x,I,M),r&&(r.faceIndex=Math.floor(p/3),t.push(r))}}else if(c!==void 0)if(Array.isArray(o))for(let g=0,E=f.length;g<E;g++){let p=f[g],m=o[p.materialIndex],x=Math.max(p.start,h.start),I=Math.min(c.count,Math.min(p.start+p.count,h.start+h.count));for(let M=x,D=I;M<D;M+=3){let T=M,y=M+1,S=M+2;r=Vf(this,m,e,i,l,u,d,T,y,S),r&&(r.faceIndex=Math.floor(M/3),r.face.materialIndex=p.materialIndex,t.push(r))}}else{let g=Math.max(0,h.start),E=Math.min(c.count,h.start+h.count);for(let p=g,m=E;p<m;p+=3){let x=p,I=p+1,M=p+2;r=Vf(this,o,e,i,l,u,d,x,I,M),r&&(r.faceIndex=Math.floor(p/3),t.push(r))}}}};function MO(n,e,t,i,r,s,o,a){let c;if(e.side===gn?c=i.intersectTriangle(o,s,r,!0,a):c=i.intersectTriangle(r,s,o,e.side===ls,a),c===null)return null;Hf.copy(a),Hf.applyMatrix4(n.matrixWorld);let l=t.ray.origin.distanceTo(Hf);return l<t.near||l>t.far?null:{distance:l,point:Hf.clone(),object:n}}function Vf(n,e,t,i,r,s,o,a,c,l){n.getVertexPosition(a,Ff),n.getVertexPosition(c,kf),n.getVertexPosition(l,Uf);let u=MO(n,e,t,i,Ff,kf,Uf,Eb);if(u){let d=new F;ts.getBarycoord(Eb,Ff,kf,Uf,d),r&&(u.uv=ts.getInterpolatedAttribute(r,a,c,l,d,new tt)),s&&(u.uv1=ts.getInterpolatedAttribute(s,a,c,l,d,new tt)),o&&(u.normal=ts.getInterpolatedAttribute(o,a,c,l,d,new F),u.normal.dot(i.direction)>0&&u.normal.multiplyScalar(-1));let f={a,b:c,c:l,normal:new F,materialIndex:0};ts.getNormal(Ff,kf,Uf,f.normal),u.face=f,u.barycoord=d}return u}var xl=class extends an{constructor(e=null,t=1,i=1,r,s,o,a,c,l=on,u=on,d,f){super(null,o,a,c,l,u,r,s,d,f),this.isDataTexture=!0,this.image={data:e,width:t,height:i},this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var Sl=class extends ni{constructor(e,t,i,r=1){super(e,t,i),this.isInstancedBufferAttribute=!0,this.meshPerAttribute=r}copy(e){return super.copy(e),this.meshPerAttribute=e.meshPerAttribute,this}toJSON(){let e=super.toJSON();return e.meshPerAttribute=this.meshPerAttribute,e.isInstancedBufferAttribute=!0,e}},wa=new wt,xb=new wt,zf=[],Sb=new ki,bO=new wt,al=new lt,cl=new Cr,ns=class extends lt{constructor(e,t,i){super(e,t),this.isInstancedMesh=!0,this.instanceMatrix=new Sl(new Float32Array(i*16),16),this.instanceColor=null,this.morphTexture=null,this.count=i,this.boundingBox=null,this.boundingSphere=null;for(let r=0;r<i;r++)this.setMatrixAt(r,bO)}computeBoundingBox(){let e=this.geometry,t=this.count;this.boundingBox===null&&(this.boundingBox=new ki),e.boundingBox===null&&e.computeBoundingBox(),this.boundingBox.makeEmpty();for(let i=0;i<t;i++)this.getMatrixAt(i,wa),Sb.copy(e.boundingBox).applyMatrix4(wa),this.boundingBox.union(Sb)}computeBoundingSphere(){let e=this.geometry,t=this.count;this.boundingSphere===null&&(this.boundingSphere=new Cr),e.boundingSphere===null&&e.computeBoundingSphere(),this.boundingSphere.makeEmpty();for(let i=0;i<t;i++)this.getMatrixAt(i,wa),cl.copy(e.boundingSphere).applyMatrix4(wa),this.boundingSphere.union(cl)}copy(e,t){return super.copy(e,t),this.instanceMatrix.copy(e.instanceMatrix),this.morphTexture=e.morphTexture!==null?e.morphTexture.clone():null,this.instanceColor=e.instanceColor!==null?e.instanceColor.clone():null,this.count=e.count,this.boundingBox=e.boundingBox!==null?e.boundingBox.clone():null,this.boundingSphere=e.boundingSphere!==null?e.boundingSphere.clone():null,this}getColorAt(e,t){return this.instanceColor===null?t.setRGB(1,1,1):t.fromArray(this.instanceColor.array,e*3)}getMatrixAt(e,t){return t.fromArray(this.instanceMatrix.array,e*16)}getMorphAt(e,t){let i=t.morphTargetInfluences,r=this.morphTexture.source.data.data,s=i.length+1,o=e*s+1;for(let a=0;a<i.length;a++)i[a]=r[o+a]}raycast(e,t){let i=this.matrixWorld,r=this.count;if(al.geometry=this.geometry,al.material=this.material,al.material!==void 0&&(this.boundingSphere===null&&this.computeBoundingSphere(),cl.copy(this.boundingSphere),cl.applyMatrix4(i),e.ray.intersectsSphere(cl)!==!1))for(let s=0;s<r;s++){this.getMatrixAt(s,wa),xb.multiplyMatrices(i,wa),al.matrixWorld=xb,al.raycast(e,zf);for(let o=0,a=zf.length;o<a;o++){let c=zf[o];c.instanceId=s,c.object=this,t.push(c)}zf.length=0}}setColorAt(e,t){return this.instanceColor===null&&(this.instanceColor=new Sl(new Float32Array(this.instanceMatrix.count*3).fill(1),3)),t.toArray(this.instanceColor.array,e*3),this}setMatrixAt(e,t){return t.toArray(this.instanceMatrix.array,e*16),this}setMorphAt(e,t){let i=t.morphTargetInfluences,r=i.length+1;this.morphTexture===null&&(this.morphTexture=new xl(new Float32Array(r*this.count),r,this.count,Nh,_i));let s=this.morphTexture.source.data.data,o=0;for(let l=0;l<i.length;l++)o+=i[l];let a=this.geometry.morphTargetsRelative?1:1-o,c=r*e;return s[c]=a,s.set(i,c+1),this}updateMorphTargets(){}dispose(){super.dispose(),this.instanceMatrix.dispose(),this.instanceColor!==null&&this.instanceColor.dispose(),this.morphTexture!==null&&(this.morphTexture.dispose(),this.morphTexture=null)}},ro=new Cr,wO=new tt(.5,.5),Gf=new F,is=class{constructor(e=new Fi,t=new Fi,i=new Fi,r=new Fi,s=new Fi,o=new Fi){this.planes=[e,t,i,r,s,o]}set(e,t,i,r,s,o){let a=this.planes;return a[0].copy(e),a[1].copy(t),a[2].copy(i),a[3].copy(r),a[4].copy(s),a[5].copy(o),this}copy(e){let t=this.planes;for(let i=0;i<6;i++)t[i].copy(e.planes[i]);return this}setFromProjectionMatrix(e,t=gi,i=!1){let r=this.planes,s=e.elements,o=s[0],a=s[1],c=s[2],l=s[3],u=s[4],d=s[5],f=s[6],h=s[7],g=s[8],E=s[9],p=s[10],m=s[11],x=s[12],I=s[13],M=s[14],D=s[15];if(r[0].setComponents(l-o,h-u,m-g,D-x).normalize(),r[1].setComponents(l+o,h+u,m+g,D+x).normalize(),r[2].setComponents(l+a,h+d,m+E,D+I).normalize(),r[3].setComponents(l-a,h-d,m-E,D-I).normalize(),i)r[4].setComponents(c,f,p,M).normalize(),r[5].setComponents(l-c,h-f,m-p,D-M).normalize();else if(r[4].setComponents(l-c,h-f,m-p,D-M).normalize(),t===gi)r[5].setComponents(l+c,h+f,m+p,D+M).normalize();else if(t===Pa)r[5].setComponents(c,f,p,M).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+t);return this}intersectsObject(e){if(e.boundingSphere!==void 0)e.boundingSphere===null&&e.computeBoundingSphere(),ro.copy(e.boundingSphere).applyMatrix4(e.matrixWorld);else{let t=e.geometry;t.boundingSphere===null&&t.computeBoundingSphere(),ro.copy(t.boundingSphere).applyMatrix4(e.matrixWorld)}return this.intersectsSphere(ro)}intersectsSprite(e){ro.center.set(0,0,0);let t=wO.distanceTo(e.center);return ro.radius=.7071067811865476+t,ro.applyMatrix4(e.matrixWorld),this.intersectsSphere(ro)}intersectsSphere(e){let t=this.planes,i=e.center,r=-e.radius;for(let s=0;s<6;s++)if(t[s].distanceToPoint(i)<r)return!1;return!0}intersectsBox(e){let t=this.planes;for(let i=0;i<6;i++){let r=t[i];if(Gf.x=r.normal.x>0?e.max.x:e.min.x,Gf.y=r.normal.y>0?e.max.y:e.min.y,Gf.z=r.normal.z>0?e.max.z:e.min.z,r.distanceToPoint(Gf)<0)return!1}return!0}containsPoint(e){let t=this.planes;for(let i=0;i<6;i++)if(t[i].distanceToPoint(e)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}},Mb=new wt,uh=class n{constructor(){this.coordinateSystem=gi,this._frustums=[],this._count=0}setFromArrayCamera(e){let t=e.cameras,i=this._frustums;for(let r=0;r<t.length;r++){let s=t[r];Mb.multiplyMatrices(s.projectionMatrix,s.matrixWorldInverse),i[r]===void 0&&(i[r]=new is),i[r].setFromProjectionMatrix(Mb,s.coordinateSystem,s.reversedDepth)}return this._count=t.length,this}getFrustum(e){return this._frustums[e]}intersectsObject(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsObject(e))return!0;return!1}intersectsSprite(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsSprite(e))return!0;return!1}intersectsSphere(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsSphere(e))return!0;return!1}intersectsBox(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsBox(e))return!0;return!1}containsPoint(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].containsPoint(e))return!0;return!1}copy(e){this.coordinateSystem=e.coordinateSystem;let t=this._frustums,i=e._frustums;for(let r=0;r<e._count;r++)t[r]===void 0&&(t[r]=new is),t[r].copy(i[r]);return this._count=e._count,this}clone(){return new n().copy(this)}};var Ba=class extends nr{constructor(e){super(),this.isPointsMaterial=!0,this.type="PointsMaterial",this.color=new Xe(16777215),this.map=null,this.alphaMap=null,this.size=1,this.sizeAttenuation=!0,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.alphaMap=e.alphaMap,this.size=e.size,this.sizeAttenuation=e.sizeAttenuation,this.fog=e.fog,this}},bb=new wt,wv=new El,jf=new Cr,Wf=new F,oo=class extends Ht{constructor(e=new Ln,t=new Ba){super(),this.isPoints=!0,this.type="Points",this.geometry=e,this.material=t,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),e.morphTargetInfluences!==void 0?this.morphTargetInfluences=e.morphTargetInfluences.slice():this.morphTargetInfluences=void 0,e.morphTargetDictionary!==void 0?this.morphTargetDictionary=Object.assign({},e.morphTargetDictionary):this.morphTargetDictionary=void 0,this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}intersectsFrustum(e){return e.intersectsObject(this)}raycast(e,t){let i=this.geometry,r=this.matrixWorld,s=e.params.Points.threshold,o=i.drawRange;if(i.boundingSphere===null&&i.computeBoundingSphere(),jf.copy(i.boundingSphere),jf.applyMatrix4(r),jf.radius+=s,e.ray.intersectsSphere(jf)===!1)return;bb.copy(r).invert(),wv.copy(e.ray).applyMatrix4(bb);let a=s/((this.scale.x+this.scale.y+this.scale.z)/3),c=a*a,l=i.index,d=i.attributes.position;if(l!==null){let f=Math.max(0,o.start),h=Math.min(l.count,o.start+o.count);for(let g=f,E=h;g<E;g++){let p=l.getX(g);Wf.fromBufferAttribute(d,p),wb(Wf,p,c,r,e,t,this)}}else{let f=Math.max(0,o.start),h=Math.min(d.count,o.start+o.count);for(let g=f,E=h;g<E;g++)Wf.fromBufferAttribute(d,g),wb(Wf,g,c,r,e,t,this)}}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let r=t[i[0]];if(r!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let s=0,o=r.length;s<o;s++){let a=r[s].name||String(s);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=s}}}}};function wb(n,e,t,i,r,s,o){let a=wv.distanceSqToPoint(n);if(a<t){let c=new F;wv.closestPointToPoint(n,c),c.applyMatrix4(i);let l=r.ray.origin.distanceTo(c);if(l<r.near||l>r.far)return;s.push({distance:l,distanceToRay:Math.sqrt(a),point:c,index:e,face:null,faceIndex:null,barycoord:null,object:o})}}var Ml=class extends an{constructor(e=[],t=uo,i,r,s,o,a,c,l,u){super(e,t,i,r,s,o,a,c,l,u),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(e){this.image=e}},bl=class extends an{constructor(e,t,i,r,s,o,a,c,l){super(e,t,i,r,s,o,a,c,l),this.isCanvasTexture=!0,this.needsUpdate=!0}};var Dr=class extends an{constructor(e,t,i=Bi,r,s,o,a=on,c=on,l,u=Tr,d=1){if(u!==Tr&&u!==Ar)throw new Error("THREE.DepthTexture: format must be either THREE.DepthFormat or THREE.DepthStencilFormat");let f={width:e,height:t,depth:d};super(f,r,s,o,a,c,u,i,l),this.isDepthTexture=!0,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(e){return super.copy(e),this.source=new ka(Object.assign({},e.image)),this.compareFunction=e.compareFunction,this}toJSON(e){let t=super.toJSON(e);return t.compareFunction=this.compareFunction,t}},wl=class extends Dr{constructor(e,t=Bi,i=uo,r,s,o=on,a=on,c,l=Tr){let u={width:e,height:e,depth:1},d=[u,u,u,u,u,u];super(e,e,t,i,r,s,o,a,c,l),this.image=d,this.isCubeDepthTexture=!0,this.isCubeTexture=!0}get images(){return this.image}set images(e){this.image=e}},Tl=class extends an{constructor(e=null){super(),this.sourceTexture=e,this.isExternalTexture=!0}copy(e){return super.copy(e),this.sourceTexture=e.sourceTexture,this}},qn=class n extends Ln{constructor(e=1,t=1,i=1,r=1,s=1,o=1){super(),this.type="BoxGeometry",this.parameters={width:e,height:t,depth:i,widthSegments:r,heightSegments:s,depthSegments:o};let a=this;r=Math.floor(r),s=Math.floor(s),o=Math.floor(o);let c=[],l=[],u=[],d=[],f=0,h=0;g("z","y","x",-1,-1,i,t,e,o,s,0),g("z","y","x",1,-1,i,t,-e,o,s,1),g("x","z","y",1,1,e,i,t,r,o,2),g("x","z","y",1,-1,e,i,-t,r,o,3),g("x","y","z",1,-1,e,t,i,r,s,4),g("x","y","z",-1,-1,e,t,-i,r,s,5),this.setIndex(c),this.setAttribute("position",new Ot(l,3)),this.setAttribute("normal",new Ot(u,3)),this.setAttribute("uv",new Ot(d,2));function g(E,p,m,x,I,M,D,T,y,S,k){let P=M/y,L=D/S,U=M/2,$=D/2,N=T/2,j=y+1,Z=S+1,G=0,se=0,q=new F;for(let C=0;C<Z;C++){let w=C*L-$;for(let ee=0;ee<j;ee++){let le=ee*P-U;q[E]=le*x,q[p]=w*I,q[m]=N,l.push(q.x,q.y,q.z),q[E]=0,q[p]=0,q[m]=T>0?1:-1,u.push(q.x,q.y,q.z),d.push(ee/y),d.push(1-C/S),G+=1}}for(let C=0;C<S;C++)for(let w=0;w<y;w++){let ee=f+w+j*C,le=f+w+j*(C+1),H=f+(w+1)+j*(C+1),te=f+(w+1)+j*C;c.push(ee,le,te),c.push(le,H,te),se+=6}a.addGroup(h,se,k),h+=se,f+=G}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.depth,e.widthSegments,e.heightSegments,e.depthSegments)}};var Cl=class n extends Ln{constructor(e=1,t=32,i=0,r=Math.PI*2){super(),this.type="CircleGeometry",this.parameters={radius:e,segments:t,thetaStart:i,thetaLength:r},t=Math.max(3,t);let s=[],o=[],a=[],c=[],l=new F,u=new tt;o.push(0,0,0),a.push(0,0,1),c.push(.5,.5);for(let d=0,f=3;d<=t;d++,f+=3){let h=i+d/t*r;l.x=e*Math.cos(h),l.y=e*Math.sin(h),o.push(l.x,l.y,l.z),a.push(0,0,1),u.x=(o[f]/e+1)/2,u.y=(o[f+1]/e+1)/2,c.push(u.x,u.y)}for(let d=1;d<=t;d++)s.push(d,d+1,0);this.setIndex(s),this.setAttribute("position",new Ot(o,3)),this.setAttribute("normal",new Ot(a,3)),this.setAttribute("uv",new Ot(c,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radius,e.segments,e.thetaStart,e.thetaLength)}},Ui=class n extends Ln{constructor(e=1,t=1,i=1,r=32,s=1,o=!1,a=0,c=Math.PI*2){super(),this.type="CylinderGeometry",this.parameters={radiusTop:e,radiusBottom:t,height:i,radialSegments:r,heightSegments:s,openEnded:o,thetaStart:a,thetaLength:c};let l=this;r=Math.floor(r),s=Math.floor(s);let u=[],d=[],f=[],h=[],g=0,E=[],p=i/2,m=0;x(),o===!1&&(e>0&&I(!0),t>0&&I(!1)),this.setIndex(u),this.setAttribute("position",new Ot(d,3)),this.setAttribute("normal",new Ot(f,3)),this.setAttribute("uv",new Ot(h,2));function x(){let M=new F,D=new F,T=0,y=(t-e)/i;for(let S=0;S<=s;S++){let k=[],P=S/s,L=P*(t-e)+e;for(let U=0;U<=r;U++){let $=U/r,N=$*c+a,j=Math.sin(N),Z=Math.cos(N);D.x=L*j,D.y=-P*i+p,D.z=L*Z,d.push(D.x,D.y,D.z),M.set(j,y,Z).normalize(),f.push(M.x,M.y,M.z),h.push($,1-P),k.push(g++)}E.push(k)}for(let S=0;S<r;S++)for(let k=0;k<s;k++){let P=E[k][S],L=E[k+1][S],U=E[k+1][S+1],$=E[k][S+1];(e>0||k!==0)&&(u.push(P,L,$),T+=3),(t>0||k!==s-1)&&(u.push(L,U,$),T+=3)}l.addGroup(m,T,0),m+=T}function I(M){let D=g,T=new tt,y=new F,S=0,k=M===!0?e:t,P=M===!0?1:-1;for(let U=1;U<=r;U++)d.push(0,p*P,0),f.push(0,P,0),h.push(.5,.5),g++;let L=g;for(let U=0;U<=r;U++){let N=U/r*c+a,j=Math.cos(N),Z=Math.sin(N);y.x=k*Z,y.y=p*P,y.z=k*j,d.push(y.x,y.y,y.z),f.push(0,P,0),T.x=j*.5+.5,T.y=Z*.5*P+.5,h.push(T.x,T.y),g++}for(let U=0;U<r;U++){let $=D+U,N=L+U;M===!0?u.push(N,N+1,$):u.push(N+1,N,$),S+=3}l.addGroup(m,S,M===!0?1:2),m+=S}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radiusTop,e.radiusBottom,e.height,e.radialSegments,e.heightSegments,e.openEnded,e.thetaStart,e.thetaLength)}},Dl=class n extends Ui{constructor(e=1,t=1,i=32,r=1,s=!1,o=0,a=Math.PI*2){super(0,e,t,i,r,s,o,a),this.type="ConeGeometry",this.parameters={radius:e,height:t,radialSegments:i,heightSegments:r,openEnded:s,thetaStart:o,thetaLength:a}}static fromJSON(e){return new n(e.radius,e.height,e.radialSegments,e.heightSegments,e.openEnded,e.thetaStart,e.thetaLength)}};var Xn=class n extends Ln{constructor(e=1,t=1,i=1,r=1){super(),this.type="PlaneGeometry",this.parameters={width:e,height:t,widthSegments:i,heightSegments:r};let s=e/2,o=t/2,a=Math.floor(i),c=Math.floor(r),l=a+1,u=c+1,d=e/a,f=t/c,h=[],g=[],E=[],p=[];for(let m=0;m<u;m++){let x=m*f-o;for(let I=0;I<l;I++){let M=I*d-s;g.push(M,-x,0),E.push(0,0,1),p.push(I/a),p.push(1-m/c)}}for(let m=0;m<c;m++)for(let x=0;x<a;x++){let I=x+l*m,M=x+l*(m+1),D=x+1+l*(m+1),T=x+1+l*m;h.push(I,M,T),h.push(M,D,T)}this.setIndex(h),this.setAttribute("position",new Ot(g,3)),this.setAttribute("normal",new Ot(E,3)),this.setAttribute("uv",new Ot(p,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.widthSegments,e.heightSegments)}};var vi=class n extends Ln{constructor(e=1,t=32,i=16,r=0,s=Math.PI*2,o=0,a=Math.PI){super(),this.type="SphereGeometry",this.parameters={radius:e,widthSegments:t,heightSegments:i,phiStart:r,phiLength:s,thetaStart:o,thetaLength:a},t=Math.max(3,Math.floor(t)),i=Math.max(2,Math.floor(i));let c=Math.min(o+a,Math.PI),l=0,u=[],d=new F,f=new F,h=[],g=[],E=[],p=[];for(let m=0;m<=i;m++){let x=[],I=m/i,M=o+I*a,D=e*Math.cos(M),T=Math.sqrt(e*e-D*D),y=0;m===0&&o===0?y=.5/t:m===i&&c===Math.PI&&(y=-.5/t);for(let S=0;S<=t;S++){let k=S/t,P=r+k*s;d.x=-T*Math.cos(P),d.y=D,d.z=T*Math.sin(P),g.push(d.x,d.y,d.z),f.copy(d).normalize(),E.push(f.x,f.y,f.z),p.push(k+y,1-I),x.push(l++)}u.push(x)}for(let m=0;m<i;m++)for(let x=0;x<t;x++){let I=u[m][x+1],M=u[m][x],D=u[m+1][x],T=u[m+1][x+1];(m!==0||o>0)&&h.push(I,M,T),(m!==i-1||c<Math.PI)&&h.push(M,D,T)}this.setIndex(h),this.setAttribute("position",new Ot(g,3)),this.setAttribute("normal",new Ot(E,3)),this.setAttribute("uv",new Ot(p,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radius,e.widthSegments,e.heightSegments,e.phiStart,e.phiLength,e.thetaStart,e.thetaLength)}};var rs=class n extends Ln{constructor(e=1,t=.4,i=12,r=48,s=Math.PI*2,o=0,a=Math.PI*2){super(),this.type="TorusGeometry",this.parameters={radius:e,tube:t,radialSegments:i,tubularSegments:r,arc:s,thetaStart:o,thetaLength:a},i=Math.floor(i),r=Math.floor(r);let c=[],l=[],u=[],d=[],f=new F,h=new F,g=new F;for(let E=0;E<=i;E++){let p=o+E/i*a;for(let m=0;m<=r;m++){let x=m/r*s;h.x=(e+t*Math.cos(p))*Math.cos(x),h.y=(e+t*Math.cos(p))*Math.sin(x),h.z=t*Math.sin(p),l.push(h.x,h.y,h.z),f.x=e*Math.cos(x),f.y=e*Math.sin(x),g.subVectors(h,f).normalize(),u.push(g.x,g.y,g.z),d.push(m/r),d.push(E/i)}}for(let E=1;E<=i;E++)for(let p=1;p<=r;p++){let m=(r+1)*E+p-1,x=(r+1)*(E-1)+p-1,I=(r+1)*(E-1)+p,M=(r+1)*E+p;c.push(m,x,M),c.push(x,I,M)}this.setIndex(c),this.setAttribute("position",new Ot(l,3)),this.setAttribute("normal",new Ot(u,3)),this.setAttribute("uv",new Ot(d,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radius,e.tube,e.radialSegments,e.tubularSegments,e.arc,e.thetaStart,e.thetaLength)}};function ho(n){let e={};for(let t in n){e[t]={};for(let i in n[t]){let r=n[t][i];if(Tb(r))r.isRenderTargetTexture?(ke("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),e[t][i]=null):e[t][i]=r.clone();else if(Array.isArray(r))if(Tb(r[0])){let s=[];for(let o=0,a=r.length;o<a;o++)s[o]=r[o].clone();e[t][i]=s}else e[t][i]=r.slice();else e[t][i]=r}}return e}function wn(n){let e={};for(let t=0;t<n.length;t++){let i=ho(n[t]);for(let r in i)e[r]=i[r]}return e}function Tb(n){return n&&(n.isColor||n.isMatrix3||n.isMatrix4||n.isVector2||n.isVector3||n.isVector4||n.isTexture||n.isQuaternion)}function TO(n){let e=[];for(let t=0;t<n.length;t++)e.push(n[t].clone());return e}function r0(n){let e=n.getRenderTarget();return e===null?n.outputColorSpace:e.isXRRenderTarget===!0?e.texture.colorSpace:st.workingColorSpace}var Ew={clone:ho,merge:wn},CO=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,DO=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,ir=class extends nr{constructor(e){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=CO,this.fragmentShader=DO,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={clipCullDistance:!1,multiDraw:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,e!==void 0&&this.setValues(e)}copy(e){return super.copy(e),this.fragmentShader=e.fragmentShader,this.vertexShader=e.vertexShader,this.uniforms=ho(e.uniforms),this.uniformsGroups=TO(e.uniformsGroups),this.defines=Object.assign({},e.defines),this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.fog=e.fog,this.lights=e.lights,this.clipping=e.clipping,this.extensions=Object.assign({},e.extensions),this.glslVersion=e.glslVersion,this.defaultAttributeValues=Object.assign({},e.defaultAttributeValues),this.index0AttributeName=e.index0AttributeName,this.uniformsNeedUpdate=e.uniformsNeedUpdate,this}toJSON(e){let t=super.toJSON(e);t.glslVersion=this.glslVersion,t.uniforms={};for(let r in this.uniforms){let o=this.uniforms[r].value;o&&o.isTexture?t.uniforms[r]={type:"t",value:o.toJSON(e).uuid}:o&&o.isColor?t.uniforms[r]={type:"c",value:o.getHex()}:o&&o.isVector2?t.uniforms[r]={type:"v2",value:o.toArray()}:o&&o.isVector3?t.uniforms[r]={type:"v3",value:o.toArray()}:o&&o.isVector4?t.uniforms[r]={type:"v4",value:o.toArray()}:o&&o.isMatrix3?t.uniforms[r]={type:"m3",value:o.toArray()}:o&&o.isMatrix4?t.uniforms[r]={type:"m4",value:o.toArray()}:t.uniforms[r]={value:o}}Object.keys(this.defines).length>0&&(t.defines=this.defines),t.vertexShader=this.vertexShader,t.fragmentShader=this.fragmentShader,t.lights=this.lights,t.clipping=this.clipping;let i={};for(let r in this.extensions)this.extensions[r]===!0&&(i[r]=!0);return Object.keys(i).length>0&&(t.extensions=i),t}fromJSON(e,t){if(super.fromJSON(e,t),e.uniforms!==void 0)for(let i in e.uniforms){let r=e.uniforms[i];switch(this.uniforms[i]={},r.type){case"t":this.uniforms[i].value=t[r.value]||null;break;case"c":this.uniforms[i].value=new Xe().setHex(r.value);break;case"v2":this.uniforms[i].value=new tt().fromArray(r.value);break;case"v3":this.uniforms[i].value=new F().fromArray(r.value);break;case"v4":this.uniforms[i].value=new Lt().fromArray(r.value);break;case"m3":this.uniforms[i].value=new Ve().fromArray(r.value);break;case"m4":this.uniforms[i].value=new wt().fromArray(r.value);break;default:this.uniforms[i].value=r.value}}if(e.defines!==void 0&&(this.defines=e.defines),e.vertexShader!==void 0&&(this.vertexShader=e.vertexShader),e.fragmentShader!==void 0&&(this.fragmentShader=e.fragmentShader),e.glslVersion!==void 0&&(this.glslVersion=e.glslVersion),e.extensions!==void 0)for(let i in e.extensions)this.extensions[i]=e.extensions[i];return e.lights!==void 0&&(this.lights=e.lights),e.clipping!==void 0&&(this.clipping=e.clipping),this}},dh=class extends ir{constructor(e){super(e),this.isRawShaderMaterial=!0,this.type="RawShaderMaterial"}},si=class extends nr{constructor(e){super(),this.isMeshStandardMaterial=!0,this.type="MeshStandardMaterial",this.defines={STANDARD:""},this.color=new Xe(16777215),this.roughness=1,this.metalness=0,this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new Xe(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Gl,this.normalScale=new tt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.roughnessMap=null,this.metalnessMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new yi,this.envMapIntensity=1,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.defines={STANDARD:""},this.color.copy(e.color),this.roughness=e.roughness,this.metalness=e.metalness,this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.emissive.copy(e.emissive),this.emissiveMap=e.emissiveMap,this.emissiveIntensity=e.emissiveIntensity,this.bumpMap=e.bumpMap,this.bumpScale=e.bumpScale,this.normalMap=e.normalMap,this.normalMapType=e.normalMapType,this.normalScale.copy(e.normalScale),this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.roughnessMap=e.roughnessMap,this.metalnessMap=e.metalnessMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.envMapIntensity=e.envMapIntensity,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.flatShading=e.flatShading,this.fog=e.fog,this}};var Il=class extends nr{constructor(e){super(),this.isMeshLambertMaterial=!0,this.type="MeshLambertMaterial",this.color=new Xe(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new Xe(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Gl,this.normalScale=new tt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new yi,this.combine=wh,this.reflectivity=1,this.envMapIntensity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.emissive.copy(e.emissive),this.emissiveMap=e.emissiveMap,this.emissiveIntensity=e.emissiveIntensity,this.bumpMap=e.bumpMap,this.bumpScale=e.bumpScale,this.normalMap=e.normalMap,this.normalMapType=e.normalMapType,this.normalScale.copy(e.normalScale),this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.specularMap=e.specularMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.combine=e.combine,this.reflectivity=e.reflectivity,this.envMapIntensity=e.envMapIntensity,this.refractionRatio=e.refractionRatio,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.flatShading=e.flatShading,this.fog=e.fog,this}},fh=class extends nr{constructor(e){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=rw,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(e)}copy(e){return super.copy(e),this.depthPacking=e.depthPacking,this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this}},hh=class extends nr{constructor(e){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(e)}copy(e){return super.copy(e),this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this}};function Ta(n,e){return!n||n.constructor===e?n:typeof e.BYTES_PER_ELEMENT=="number"?new e(n):Array.prototype.slice.call(n)}function $f(n){return n!==void 0&&n.inTangents!==void 0&&n.outTangents!==void 0}var ss=class{constructor(e,t,i,r){this.parameterPositions=e,this._cachedIndex=0,this.resultBuffer=r!==void 0?r:new t.constructor(i),this.sampleValues=t,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(e){let t=this.parameterPositions,i=this._cachedIndex,r=t[i],s=t[i-1];n:{e:{let o;t:{i:if(!(e<r)){for(let a=i+2;;){if(r===void 0){if(e<s)break i;return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(s=r,r=t[++i],e<r)break e}o=t.length;break t}if(!(e>=s)){let a=t[1];e<a&&(i=2,s=a);for(let c=i-2;;){if(s===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===c)break;if(r=s,s=t[--i-1],e>=s)break e}o=i,i=0;break t}break n}for(;i<o;){let a=i+o>>>1;e<t[a]?o=a:i=a+1}if(r=t[i],s=t[i-1],s===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(r===void 0)return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,s,r)}return this.interpolate_(i,s,e,r)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(e){let t=this.resultBuffer,i=this.sampleValues,r=this.valueSize,s=e*r;for(let o=0;o!==r;++o)t[o]=i[s+o];return t}interpolate_(){throw new Error("THREE.Interpolant: Call to abstract method.")}intervalChanged_(){}},ph=class extends ss{constructor(e,t,i,r){super(e,t,i,r),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:Sv,endingEnd:Sv}}intervalChanged_(e,t,i){let r=this.parameterPositions,s=e-2,o=e+1,a=r[s],c=r[o];if(a===void 0)switch(this.getSettings_().endingStart){case Mv:s=e,a=2*t-i;break;case bv:s=r.length-2,a=t+r[s]-r[s+1];break;default:s=e,a=i}if(c===void 0)switch(this.getSettings_().endingEnd){case Mv:o=e,c=2*i-t;break;case bv:o=1,c=i+r[1]-r[0];break;default:o=e-1,c=t}let l=(i-t)*.5,u=this.valueSize;this._weightPrev=l/(t-a),this._weightNext=l/(c-i),this._offsetPrev=s*u,this._offsetNext=o*u}interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=this._offsetPrev,d=this._offsetNext,f=this._weightPrev,h=this._weightNext,g=(i-t)/(r-t),E=g*g,p=E*g,m=-f*p+2*f*E-f*g,x=(1+f)*p+(-1.5-2*f)*E+(-.5+f)*g+1,I=(-1-h)*p+(1.5+h)*E+.5*g,M=h*p-h*E;for(let D=0;D!==a;++D)s[D]=m*o[u+D]+x*o[l+D]+I*o[c+D]+M*o[d+D];return s}},mh=class extends ss{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=(i-t)/(r-t),d=1-u;for(let f=0;f!==a;++f)s[f]=o[l+f]*d+o[c+f]*u;return s}},gh=class extends ss{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e){return this.copySampleValue_(e-1)}},yh=class extends ss{interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=this.inTangents,d=this.outTangents;if(!u||!d){let g=(i-t)/(r-t),E=1-g;for(let p=0;p!==a;++p)s[p]=o[l+p]*E+o[c+p]*g;return s}let f=a*2,h=e-1;for(let g=0;g!==a;++g){let E=o[l+g],p=o[c+g],m=h*f+g*2,x=d[m],I=d[m+1],M=e*f+g*2,D=u[M],T=u[M+1],y=AO(i,t,x,D,r);s[g]=xw(y,E,I,T,p)}return s}};function xw(n,e,t,i,r){let s=1-n;return s*s*s*e+3*s*s*n*t+3*s*n*n*i+n*n*n*r}function IO(n,e,t,i,r){let s=1-n;return 3*s*s*(t-e)+6*s*n*(i-t)+3*n*n*(r-i)}function AO(n,e,t,i,r){let s=(n-e)/(r-e);for(let o=0;o<8;o++){let a=xw(s,e,t,i,r)-n;if(Math.abs(a)<1e-10)break;let c=IO(s,e,t,i,r);if(Math.abs(c)<1e-10)break;s=Math.max(0,Math.min(1,s-a/c))}return s}var oi=class{constructor(e,t,i,r){if(e===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(t===void 0||t.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+e);this.name=e,this.times=Ta(t,this.TimeBufferType),this.values=Ta(i,this.ValueBufferType),this.setInterpolation(r||this.DefaultInterpolation)}static toJSON(e){let t=e.constructor,i;if(t.toJSON!==this.toJSON)i=t.toJSON(e);else{i={name:e.name,times:Ta(e.times,Array),values:Ta(e.values,Array)};let r=e.getInterpolation();r!==e.DefaultInterpolation&&(i.interpolation=r),$f(e.settings)&&(i.settings={inTangents:Ta(e.settings.inTangents,Array),outTangents:Ta(e.settings.outTangents,Array)})}return i.type=e.ValueTypeName,i}InterpolantFactoryMethodDiscrete(e){return new gh(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodLinear(e){return new mh(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodSmooth(e){return new ph(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodBezier(e){let t=new yh(this.times,this.values,this.getValueSize(),e);return this.settings&&(t.inTangents=this.settings.inTangents,t.outTangents=this.settings.outTangents),t}setInterpolation(e){let t;switch(e){case fl:t=this.InterpolantFactoryMethodDiscrete;break;case oh:t=this.InterpolantFactoryMethodLinear;break;case Yf:t=this.InterpolantFactoryMethodSmooth;break;case xv:t=this.InterpolantFactoryMethodBezier;break}if(t===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(e!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return ke("KeyframeTrack:",i),this}return this.createInterpolant=t,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return fl;case this.InterpolantFactoryMethodLinear:return oh;case this.InterpolantFactoryMethodSmooth:return Yf;case this.InterpolantFactoryMethodBezier:return xv}}getValueSize(){return this.values.length/this.times.length}shift(e){if(e!==0){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]+=e;$f(this.settings)&&(Cb(this.settings.inTangents,e),Cb(this.settings.outTangents,e))}return this}scale(e){if(e!==1){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]*=e;$f(this.settings)&&(Db(this.settings.inTangents,e),Db(this.settings.outTangents,e))}return this}trim(e,t){let i=this.times,r=i.length,s=0,o=r-1;for(;s!==r&&i[s]<e;)++s;for(;o!==-1&&i[o]>t;)--o;if(++o,s!==0||o!==r){s>=o&&(o=Math.max(o,1),s=o-1);let a=this.getValueSize();this.times=i.slice(s,o),this.values=this.values.slice(s*a,o*a)}return this}validate(){let e=!0,t=this.getValueSize();t-Math.floor(t)!==0&&(He("KeyframeTrack: Invalid value size in track.",this),e=!1);let i=this.times,r=this.values,s=i.length;s===0&&(He("KeyframeTrack: Track is empty.",this),e=!1);let o=null;for(let a=0;a!==s;a++){let c=i[a];if(typeof c=="number"&&isNaN(c)){He("KeyframeTrack: Time is not a valid number.",this,a,c),e=!1;break}if(o!==null&&o>c){He("KeyframeTrack: Out of order keys.",this,a,c,o),e=!1;break}o=c}if(r!==void 0&&WP(r))for(let a=0,c=r.length;a!==c;++a){let l=r[a];if(isNaN(l)){He("KeyframeTrack: Value is not a valid number.",this,a,l),e=!1;break}}return e}optimize(){let e=this.times.slice(),t=this.values.slice(),i=this.getValueSize(),r=this.getInterpolation()===Yf,s=e.length-1,o=1;for(let a=1;a<s;++a){let c=!1,l=e[a],u=e[a+1];if(l!==u&&(a!==1||l!==e[0]))if(r)c=!0;else{let d=a*i,f=d-i,h=d+i;for(let g=0;g!==i;++g){let E=t[d+g];if(E!==t[f+g]||E!==t[h+g]){c=!0;break}}}if(c){if(a!==o){e[o]=e[a];let d=a*i,f=o*i;for(let h=0;h!==i;++h)t[f+h]=t[d+h]}++o}}if(s>0){e[o]=e[s];for(let a=s*i,c=o*i,l=0;l!==i;++l)t[c+l]=t[a+l];++o}return o!==e.length?(this.times=e.slice(0,o),this.values=t.slice(0,o*i)):(this.times=e,this.values=t),this}clone(){let e=this.times.slice(),t=this.values.slice(),i=this.constructor,r=new i(this.name,e,t);return r.createInterpolant=this.createInterpolant,$f(this.settings)&&(r.settings={inTangents:this.settings.inTangents.slice(),outTangents:this.settings.outTangents.slice()}),r}};function Cb(n,e){for(let t=0,i=n.length;t!==i;t+=2)n[t]+=e}function Db(n,e){for(let t=0,i=n.length;t!==i;t+=2)n[t]*=e}oi.prototype.ValueTypeName="";oi.prototype.TimeBufferType=Float32Array;oi.prototype.ValueBufferType=Float32Array;oi.prototype.DefaultInterpolation=oh;var os=class extends oi{constructor(e,t,i){super(e,t,i)}};os.prototype.ValueTypeName="bool";os.prototype.ValueBufferType=Array;os.prototype.DefaultInterpolation=fl;os.prototype.InterpolantFactoryMethodLinear=void 0;os.prototype.InterpolantFactoryMethodSmooth=void 0;var vh=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}};vh.prototype.ValueTypeName="color";var _h=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}};_h.prototype.ValueTypeName="number";var Eh=class extends ss{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let s=this.resultBuffer,o=this.sampleValues,a=this.valueSize,c=(i-t)/(r-t),l=e*a;for(let u=l+a;l!==u;l+=4)$n.slerpFlat(s,0,o,l-a,o,l,c);return s}},Al=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}InterpolantFactoryMethodLinear(e){return new Eh(this.times,this.values,this.getValueSize(),e)}};Al.prototype.ValueTypeName="quaternion";Al.prototype.InterpolantFactoryMethodSmooth=void 0;var as=class extends oi{constructor(e,t,i){super(e,t,i)}};as.prototype.ValueTypeName="string";as.prototype.ValueBufferType=Array;as.prototype.DefaultInterpolation=fl;as.prototype.InterpolantFactoryMethodLinear=void 0;as.prototype.InterpolantFactoryMethodSmooth=void 0;var xh=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}};xh.prototype.ValueTypeName="vector";var Kf={enabled:!1,files:{},add:function(n,e){this.enabled!==!1&&(Ib(n)||(this.files[n]=e))},get:function(n){if(this.enabled!==!1&&!Ib(n))return this.files[n]},remove:function(n){delete this.files[n]},clear:function(){this.files={}}};function Ib(n){try{let e=n.slice(n.indexOf(":")+1);return new URL(e).protocol==="blob:"}catch{return!1}}var Sh=class{constructor(e,t,i){let r=this,s=!1,o=0,a=0,c,l=[];this.onStart=void 0,this.onLoad=e,this.onProgress=t,this.onError=i,this._abortController=null,this.itemStart=function(u){a++,s===!1&&r.onStart!==void 0&&r.onStart(u,o,a),s=!0},this.itemEnd=function(u){o++,r.onProgress!==void 0&&r.onProgress(u,o,a),o===a&&(s=!1,r.onLoad!==void 0&&r.onLoad())},this.itemError=function(u){r.onError!==void 0&&r.onError(u)},this.resolveURL=function(u){return u=u.normalize("NFC"),c?c(u):u},this.setURLModifier=function(u){return c=u,this},this.addHandler=function(u,d){return l.push(u,d),this},this.removeHandler=function(u){let d=l.indexOf(u);return d!==-1&&l.splice(d,2),this},this.getHandler=function(u){for(let d=0,f=l.length;d<f;d+=2){let h=l[d],g=l[d+1];if(h.global&&(h.lastIndex=0),h.test(u))return g}return null},this.abort=function(){return this.abortController.abort(),this._abortController=null,this}}get abortController(){return this._abortController||(this._abortController=new AbortController),this._abortController}},Sw=new Sh,Ha=class{constructor(e){this.manager=e!==void 0?e:Sw,this.crossOrigin="anonymous",this.withCredentials=!1,this.path="",this.resourcePath="",this.requestHeader={},this.priority="auto",this.cache="default",typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}load(){}loadAsync(e,t){let i=this;return new Promise(function(r,s){i.load(e,r,t,s)})}parse(){}setCrossOrigin(e){return this.crossOrigin=e,this}setWithCredentials(e){return this.withCredentials=e,this}setPath(e){return this.path=e,this}setResourcePath(e){return this.resourcePath=e,this}setRequestHeader(e){return this.requestHeader=e,this}setPriority(e){return this.priority=e,this}setCache(e){return this.cache=e,this}abort(){return this}};Ha.DEFAULT_MATERIAL_NAME="__DEFAULT";var Ca=new WeakMap,Mh=class extends Ha{constructor(e){super(e)}load(e,t,i,r){this.path!==void 0&&(e=this.path+e),e=this.manager.resolveURL(e);let s=this,o=Kf.get(`image:${e}`);if(o!==void 0){if(o.complete===!0)s.manager.itemStart(e),setTimeout(function(){t&&t(o),s.manager.itemEnd(e)},0);else{let d=Ca.get(o);d===void 0&&(d=[],Ca.set(o,d)),d.push({onLoad:t,onError:r})}return o}let a=Oa("img");function c(){u(),t&&t(this);let d=Ca.get(this)||[];for(let f=0;f<d.length;f++){let h=d[f];h.onLoad&&h.onLoad(this)}Ca.delete(this),s.manager.itemEnd(e)}function l(d){u(),r&&r(d),Kf.remove(`image:${e}`);let f=Ca.get(this)||[];for(let h=0;h<f.length;h++){let g=f[h];g.onError&&g.onError(d)}Ca.delete(this),s.manager.itemError(e),s.manager.itemEnd(e)}function u(){a.removeEventListener("load",c,!1),a.removeEventListener("error",l,!1)}return a.addEventListener("load",c,!1),a.addEventListener("error",l,!1),e.slice(0,5)!=="data:"&&this.crossOrigin!==void 0&&(a.crossOrigin=this.crossOrigin),Kf.add(`image:${e}`,a),s.manager.itemStart(e),a.fetchPriority=this.priority,a.src=e,a}};var Va=class extends Ha{constructor(e){super(e)}load(e,t,i,r){let s=new an,o=new Mh(this.manager);return o.setPriority(this.priority),o.setCache(this.cache),o.setCrossOrigin(this.crossOrigin),o.setPath(this.path),o.load(e,function(a){s.image=a,s.needsUpdate=!0,t!==void 0&&t(s)},i,r),s}},za=class extends Ht{static registerNode(e){this.prototype._lightNode=e}constructor(e,t=1){super(),this.isLight=!0,this.type="Light",this.color=new Xe(e),this.intensity=t}copy(e,t){return super.copy(e,t),this.color.copy(e.color),this.intensity=e.intensity,this}toJSON(e){let t=super.toJSON(e);return t.object.color=this.color.getHex(),t.object.intensity=this.intensity,t}},Rl=class extends za{constructor(e,t,i){super(e,i),this.isHemisphereLight=!0,this.type="HemisphereLight",this.position.copy(Ht.DEFAULT_UP),this.updateMatrix(),this.groundColor=new Xe(t)}copy(e,t){return super.copy(e,t),this.groundColor.copy(e.groundColor),this}toJSON(e){let t=super.toJSON(e);return t.object.groundColor=this.groundColor.getHex(),t}},Ev=new wt,Ab=new F,Rb=new F,Nl=class{constructor(e){this.camera=e,this.intensity=1,this.bias=0,this.biasNode=null,this.normalBias=0,this.radius=1,this.blurSamples=8,this.mapSize=new tt(512,512),this.mapType=Yn,this.map=null,this.mapPass=null,this.matrix=new wt,this.autoUpdate=!0,this.needsUpdate=!1,this._frustum=new is,this._frameExtents=new tt(1,1),this._viewportCount=1,this._viewports=[new Lt(0,0,1,1)]}getViewportCount(){return this._viewportCount}getCamera(){return this.camera}getFrustum(){return this._frustum}updateMatrices(e){let t=this.camera;Ab.setFromMatrixPosition(e.matrixWorld),t.position.copy(Ab),Rb.setFromMatrixPosition(e.target.matrixWorld),t.lookAt(Rb),t.updateMatrixWorld(),this._updateMatrix(t,this.matrix,this._frustum)}_updateMatrix(e,t,i,r){Ev.multiplyMatrices(e.projectionMatrix,e.matrixWorldInverse),i.setFromProjectionMatrix(Ev,e.coordinateSystem,e.reversedDepth);let s=this._frameExtents,o=r?r.z/s.x:1,a=r?r.w/s.y:1,c=r?r.x/s.x:0,l=r?r.y/s.y:0;e.coordinateSystem===Pa||e.reversedDepth?t.set(.5*o,0,0,.5*o+c,0,.5*a,0,.5*a+l,0,0,1,0,0,0,0,1):t.set(.5*o,0,0,.5*o+c,0,.5*a,0,.5*a+l,0,0,.5,.5,0,0,0,1),t.multiply(Ev)}getViewport(e){return this._viewports[e]}getFrameExtents(){return this._frameExtents}dispose(){this.map&&this.map.dispose(),this.mapPass&&this.mapPass.dispose()}copy(e){return this.camera=e.camera.clone(),this.intensity=e.intensity,this.bias=e.bias,this.radius=e.radius,this.autoUpdate=e.autoUpdate,this.needsUpdate=e.needsUpdate,this.normalBias=e.normalBias,this.blurSamples=e.blurSamples,this.mapSize.copy(e.mapSize),this.mapType=e.mapType,this.biasNode=e.biasNode,this}clone(){return new this.constructor().copy(this)}toJSON(){let e={};return e.intensity=this.intensity,e.bias=this.bias,e.normalBias=this.normalBias,e.radius=this.radius,e.blurSamples=this.blurSamples,e.mapSize=this.mapSize.toArray(),e.mapType=this.mapType,e.camera=this.camera.toJSON(!1).object,delete e.camera.matrix,e}},qf=new F,Xf=new $n,Qi=new F,Pl=class extends Ht{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new wt,this.projectionMatrix=new wt,this.projectionMatrixInverse=new wt,this.coordinateSystem=gi,this._reversedDepth=!1}get reversedDepth(){return this._reversedDepth}copy(e,t){return super.copy(e,t),this.matrixWorldInverse.copy(e.matrixWorldInverse),this.projectionMatrix.copy(e.projectionMatrix),this.projectionMatrixInverse.copy(e.projectionMatrixInverse),this.coordinateSystem=e.coordinateSystem,this}getWorldDirection(e){return super.getWorldDirection(e).negate()}updateMatrixWorld(e){super.updateMatrixWorld(e),this.matrixWorld.decompose(qf,Xf,Qi),Qi.x===1&&Qi.y===1&&Qi.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(qf,Xf,Qi.set(1,1,1)).invert()}updateWorldMatrix(e,t,i=!1){super.updateWorldMatrix(e,t,i),this.matrixWorld.decompose(qf,Xf,Qi),Qi.x===1&&Qi.y===1&&Qi.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(qf,Xf,Qi.set(1,1,1)).invert()}clone(){return new this.constructor().copy(this)}},es=new F,Nb=new tt,Pb=new tt,bn=class extends Pl{constructor(e=50,t=1,i=.1,r=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=e,this.zoom=1,this.near=i,this.far=r,this.focus=10,this.aspect=t,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.fov=e.fov,this.zoom=e.zoom,this.near=e.near,this.far=e.far,this.focus=e.focus,this.aspect=e.aspect,this.view=e.view===null?null:Object.assign({},e.view),this.filmGauge=e.filmGauge,this.filmOffset=e.filmOffset,this}setFocalLength(e){let t=.5*this.getFilmHeight()/e;this.fov=Fa*2*Math.atan(t),this.updateProjectionMatrix()}getFocalLength(){let e=Math.tan(ul*.5*this.fov);return .5*this.getFilmHeight()/e}getEffectiveFOV(){return Fa*2*Math.atan(Math.tan(ul*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}getViewBounds(e,t,i){es.set(-1,-1,.5).applyMatrix4(this.projectionMatrixInverse),t.set(es.x,es.y).multiplyScalar(-e/es.z),es.set(1,1,.5).applyMatrix4(this.projectionMatrixInverse),i.set(es.x,es.y).multiplyScalar(-e/es.z)}getViewSize(e,t){return this.getViewBounds(e,Nb,Pb),t.subVectors(Pb,Nb)}setViewOffset(e,t,i,r,s,o){this.aspect=e/t,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=s,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=this.near,t=e*Math.tan(ul*.5*this.fov)/this.zoom,i=2*t,r=this.aspect*i,s=-.5*r,o=this.view;if(this.view!==null&&this.view.enabled){let c=o.fullWidth,l=o.fullHeight;s+=o.offsetX*r/c,t-=o.offsetY*i/l,r*=o.width/c,i*=o.height/l}let a=this.filmOffset;a!==0&&(s+=e*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(s,s+r,t,t-i,e,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.fov=this.fov,t.object.zoom=this.zoom,t.object.near=this.near,t.object.far=this.far,t.object.focus=this.focus,t.object.aspect=this.aspect,this.view!==null&&(t.object.view=Object.assign({},this.view)),t.object.filmGauge=this.filmGauge,t.object.filmOffset=this.filmOffset,t}};var Tv=class extends Nl{constructor(){super(new bn(90,1,.5,500)),this.isPointLightShadow=!0}},cs=class extends za{constructor(e,t,i=0,r=2){super(e,t),this.isPointLight=!0,this.type="PointLight",this.distance=i,this.decay=r,this.shadow=new Tv}get power(){return this.intensity*4*Math.PI}set power(e){this.intensity=e/(4*Math.PI)}dispose(){super.dispose(),this.shadow.dispose()}copy(e,t){return super.copy(e,t),this.distance=e.distance,this.decay=e.decay,this.shadow=e.shadow.clone(),this}toJSON(e){let t=super.toJSON(e);return t.object.distance=this.distance,t.object.decay=this.decay,t.object.shadow=this.shadow.toJSON(),t}},Ol=class extends Pl{constructor(e=-1,t=1,i=1,r=-1,s=.1,o=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=e,this.right=t,this.top=i,this.bottom=r,this.near=s,this.far=o,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.left=e.left,this.right=e.right,this.top=e.top,this.bottom=e.bottom,this.near=e.near,this.far=e.far,this.zoom=e.zoom,this.view=e.view===null?null:Object.assign({},e.view),this}setViewOffset(e,t,i,r,s,o){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=s,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=(this.right-this.left)/(2*this.zoom),t=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,r=(this.top+this.bottom)/2,s=i-e,o=i+e,a=r+t,c=r-t;if(this.view!==null&&this.view.enabled){let l=(this.right-this.left)/this.view.fullWidth/this.zoom,u=(this.top-this.bottom)/this.view.fullHeight/this.zoom;s+=l*this.view.offsetX,o=s+l*this.view.width,a-=u*this.view.offsetY,c=a-u*this.view.height}this.projectionMatrix.makeOrthographic(s,o,a,c,this.near,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.zoom=this.zoom,t.object.left=this.left,t.object.right=this.right,t.object.top=this.top,t.object.bottom=this.bottom,t.object.near=this.near,t.object.far=this.far,this.view!==null&&(t.object.view=Object.assign({},this.view)),t}},Cv=class extends Nl{constructor(){super(new Ol(-5,5,5,-5,.5,500)),this.isDirectionalLightShadow=!0}},Ga=class extends za{constructor(e,t){super(e,t),this.isDirectionalLight=!0,this.type="DirectionalLight",this.position.copy(Ht.DEFAULT_UP),this.updateMatrix(),this.target=new Ht,this.shadow=new Cv}dispose(){super.dispose(),this.shadow.dispose()}copy(e){return super.copy(e),this.target=e.target.clone(),this.shadow=e.shadow.clone(),this}toJSON(e){let t=super.toJSON(e);return t.object.shadow=this.shadow.toJSON(),t.object.target=this.target.uuid,t}};var Da=-90,Ia=1,ja=class extends Ht{constructor(e,t,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let r=new bn(Da,Ia,e,t);r.layers=this.layers,this.add(r);let s=new bn(Da,Ia,e,t);s.layers=this.layers,this.add(s);let o=new bn(Da,Ia,e,t);o.layers=this.layers,this.add(o);let a=new bn(Da,Ia,e,t);a.layers=this.layers,this.add(a);let c=new bn(Da,Ia,e,t);c.layers=this.layers,this.add(c);let l=new bn(Da,Ia,e,t);l.layers=this.layers,this.add(l)}updateCoordinateSystem(){let e=this.coordinateSystem,t=this.children.concat(),[i,r,s,o,a,c]=t;for(let l of t)this.remove(l);if(e===gi)i.up.set(0,1,0),i.lookAt(1,0,0),r.up.set(0,1,0),r.lookAt(-1,0,0),s.up.set(0,0,-1),s.lookAt(0,1,0),o.up.set(0,0,1),o.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),c.up.set(0,1,0),c.lookAt(0,0,-1);else if(e===Pa)i.up.set(0,-1,0),i.lookAt(-1,0,0),r.up.set(0,-1,0),r.lookAt(1,0,0),s.up.set(0,0,1),s.lookAt(0,1,0),o.up.set(0,0,-1),o.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),c.up.set(0,-1,0),c.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+e);for(let l of t)this.add(l),l.updateMatrixWorld()}update(e,t){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:r}=this;this.coordinateSystem!==e.coordinateSystem&&(this.coordinateSystem=e.coordinateSystem,this.updateCoordinateSystem());let[s,o,a,c,l,u]=this.children,d=e.getRenderTarget(),f=e.getActiveCubeFace(),h=e.getActiveMipmapLevel(),g=e.xr.enabled;e.xr.enabled=!1;let E=i.texture.mipmapsAutoUpdate;i.texture.mipmapsAutoUpdate=!1;let p=!1;e.isWebGLRenderer===!0?p=e.state.buffers.depth.getReversed():p=e.reversedDepthBuffer,e.setRenderTarget(i,0,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,s),e.setRenderTarget(i,1,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,o),e.setRenderTarget(i,2,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,a),e.setRenderTarget(i,3,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,c),e.setRenderTarget(i,4,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,l),i.texture.mipmapsAutoUpdate=E,e.setRenderTarget(i,5,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,u),e.setRenderTarget(d,f,h),e.xr.enabled=g,i.texture.needsPMREMUpdate=!0}},bh=class extends bn{constructor(e=[]){super(),this.isArrayCamera=!0,this.isMultiViewCamera=!1,this.cameras=e,this.perCameraFrustumCulled=!1}};var s0="\\[\\]\\.:\\/",RO=new RegExp("["+s0+"]","g"),o0="[^"+s0+"]",NO="[^"+s0.replace("\\.","")+"]",PO=/((?:WC+[\/:])*)/.source.replace("WC",o0),OO=/(WCOD+)?/.source.replace("WCOD",NO),LO=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",o0),FO=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",o0),kO=new RegExp("^"+PO+OO+LO+FO+"$"),UO=["material","materials","bones","map"],Dv=class{constructor(e,t,i){let r=i||Nt.parseTrackName(t);this._targetGroup=e,this._bindings=e.subscribe_(t,r)}getValue(e,t){this.bind();let i=this._targetGroup.nCachedObjects_,r=this._bindings[i];r!==void 0&&r.getValue(e,t)}setValue(e,t){let i=this._bindings;for(let r=this._targetGroup.nCachedObjects_,s=i.length;r!==s;++r)i[r].setValue(e,t)}bind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].bind()}unbind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].unbind()}},Nt=class n{constructor(e,t,i){this.path=t,this.parsedPath=i||n.parseTrackName(t),this.node=n.findNode(e,this.parsedPath.nodeName),this.rootNode=e,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(e,t,i){return e&&e.isAnimationObjectGroup?new n.Composite(e,t,i):new n(e,t,i)}static sanitizeNodeName(e){return e.replace(/\s/g,"_").replace(RO,"")}static parseTrackName(e){let t=kO.exec(e);if(t===null)throw new Error("THREE.PropertyBinding: Cannot parse trackName: "+e);let i={nodeName:t[2],objectName:t[3],objectIndex:t[4],propertyName:t[5],propertyIndex:t[6]},r=i.nodeName&&i.nodeName.lastIndexOf(".");if(r!==void 0&&r!==-1){let s=i.nodeName.substring(r+1);UO.indexOf(s)!==-1&&(i.nodeName=i.nodeName.substring(0,r),i.objectName=s)}if(i.propertyName===null||i.propertyName.length===0)throw new Error("THREE.PropertyBinding: can not parse propertyName from trackName: "+e);return i}static findNode(e,t){if(t===void 0||t===""||t==="."||t===-1||t===e.name||t===e.uuid)return e;if(e.skeleton){let i=e.skeleton.getBoneByName(t);if(i!==void 0)return i}if(e.children){let i=function(s){for(let o=0;o<s.length;o++){let a=s[o];if(a.name===t||a.uuid===t)return a;let c=i(a.children);if(c)return c}return null},r=i(e.children);if(r)return r}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(e,t){e[t]=this.targetObject[this.propertyName]}_getValue_array(e,t){let i=this.resolvedProperty;for(let r=0,s=i.length;r!==s;++r)e[t++]=i[r]}_getValue_arrayElement(e,t){e[t]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(e,t){this.resolvedProperty.toArray(e,t)}_setValue_direct(e,t){this.targetObject[this.propertyName]=e[t]}_setValue_direct_setNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(e,t){let i=this.resolvedProperty;for(let r=0,s=i.length;r!==s;++r)i[r]=e[t++]}_setValue_array_setNeedsUpdate(e,t){let i=this.resolvedProperty;for(let r=0,s=i.length;r!==s;++r)i[r]=e[t++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(e,t){let i=this.resolvedProperty;for(let r=0,s=i.length;r!==s;++r)i[r]=e[t++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(e,t){this.resolvedProperty[this.propertyIndex]=e[t]}_setValue_arrayElement_setNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(e,t){this.resolvedProperty.fromArray(e,t)}_setValue_fromArray_setNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(e,t){this.bind(),this.getValue(e,t)}_setValue_unbound(e,t){this.bind(),this.setValue(e,t)}bind(){let e=this.node,t=this.parsedPath,i=t.objectName,r=t.propertyName,s=t.propertyIndex;if(e||(e=n.findNode(this.rootNode,t.nodeName),this.node=e),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!e){ke("PropertyBinding: No target node found for track: "+this.path+".");return}if(i){let l=t.objectIndex;switch(i){case"materials":if(!e.material){He("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.materials){He("PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}e=e.material.materials;break;case"bones":if(!e.skeleton){He("PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}e=e.skeleton.bones;for(let u=0;u<e.length;u++)if(e[u].name===l){l=u;break}break;case"map":if("map"in e){e=e.map;break}if(!e.material){He("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.map){He("PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}e=e.material.map;break;default:if(e[i]===void 0){He("PropertyBinding: Can not bind to objectName of node undefined.",this);return}e=e[i]}if(l!==void 0){if(e[l]===void 0){He("PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,e);return}e=e[l]}}let o=e[r];if(o===void 0){let l=t.nodeName;He("PropertyBinding: Trying to update property for track: "+l+"."+r+" but it wasn't found.",e);return}let a=this.Versioning.None;this.targetObject=e,e.isMaterial===!0?a=this.Versioning.NeedsUpdate:e.isObject3D===!0&&(a=this.Versioning.MatrixWorldNeedsUpdate);let c=this.BindingType.Direct;if(s!==void 0){if(r==="morphTargetInfluences"){if(!e.geometry){He("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!e.geometry.morphAttributes){He("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}e.morphTargetDictionary[s]!==void 0&&(s=e.morphTargetDictionary[s])}c=this.BindingType.ArrayElement,this.resolvedProperty=o,this.propertyIndex=s}else o.fromArray!==void 0&&o.toArray!==void 0?(c=this.BindingType.HasFromToArray,this.resolvedProperty=o):Array.isArray(o)?(c=this.BindingType.EntireArray,this.resolvedProperty=o):this.propertyName=r;this.getValue=this.GetterByBindingType[c],this.setValue=this.SetterByBindingTypeAndVersioning[c][a]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}};Nt.Composite=Dv;Nt.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};Nt.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};Nt.prototype.GetterByBindingType=[Nt.prototype._getValue_direct,Nt.prototype._getValue_array,Nt.prototype._getValue_arrayElement,Nt.prototype._getValue_toArray];Nt.prototype.SetterByBindingTypeAndVersioning=[[Nt.prototype._setValue_direct,Nt.prototype._setValue_direct_setNeedsUpdate,Nt.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[Nt.prototype._setValue_array,Nt.prototype._setValue_array_setNeedsUpdate,Nt.prototype._setValue_array_setMatrixWorldNeedsUpdate],[Nt.prototype._setValue_arrayElement,Nt.prototype._setValue_arrayElement_setNeedsUpdate,Nt.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[Nt.prototype._setValue_fromArray,Nt.prototype._setValue_fromArray_setNeedsUpdate,Nt.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var CZ=new Float32Array(1);var Iv=class{static{this.prototype.isMatrix2=!0}constructor(e,t,i,r){this.elements=[1,0,0,1],e!==void 0&&this.set(e,t,i,r)}identity(){return this.set(1,0,0,1),this}fromArray(e,t=0){for(let i=0;i<4;i++)this.elements[i]=e[i+t];return this}set(e,t,i,r){let s=this.elements;return s[0]=e,s[2]=t,s[1]=i,s[3]=r,this}};function a0(n,e,t,i){let r=BO(i);switch(t){case qv:return n*e;case Nh:return n*e/r.components*r.byteLength;case Ph:return n*e/r.components*r.byteLength;case us:return n*e*2/r.components*r.byteLength;case Oh:return n*e*2/r.components*r.byteLength;case Xv:return n*e*3/r.components*r.byteLength;case Vi:return n*e*4/r.components*r.byteLength;case Lh:return n*e*4/r.components*r.byteLength;case kl:case Ul:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case Bl:case Hl:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case kh:case Bh:return Math.max(n,16)*Math.max(e,8)/4;case Fh:case Uh:return Math.max(n,8)*Math.max(e,8)/2;case Hh:case Vh:case Gh:case jh:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case zh:case Vl:case Wh:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case $h:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case qh:return Math.floor((n+4)/5)*Math.floor((e+3)/4)*16;case Xh:return Math.floor((n+4)/5)*Math.floor((e+4)/5)*16;case Yh:return Math.floor((n+5)/6)*Math.floor((e+4)/5)*16;case Zh:return Math.floor((n+5)/6)*Math.floor((e+5)/6)*16;case Kh:return Math.floor((n+7)/8)*Math.floor((e+4)/5)*16;case Jh:return Math.floor((n+7)/8)*Math.floor((e+5)/6)*16;case Qh:return Math.floor((n+7)/8)*Math.floor((e+7)/8)*16;case ep:return Math.floor((n+9)/10)*Math.floor((e+4)/5)*16;case tp:return Math.floor((n+9)/10)*Math.floor((e+5)/6)*16;case np:return Math.floor((n+9)/10)*Math.floor((e+7)/8)*16;case ip:return Math.floor((n+9)/10)*Math.floor((e+9)/10)*16;case rp:return Math.floor((n+11)/12)*Math.floor((e+9)/10)*16;case sp:return Math.floor((n+11)/12)*Math.floor((e+11)/12)*16;case op:case ap:case cp:return Math.ceil(n/4)*Math.ceil(e/4)*16;case lp:case up:return Math.ceil(n/4)*Math.ceil(e/4)*8;case zl:case dp:return Math.ceil(n/4)*Math.ceil(e/4)*16}throw new Error(`Unable to determine texture byte length for ${t} format.`)}function BO(n){switch(n){case Yn:case Gv:return{byteLength:1,components:1};case Xa:case jv:case Hi:return{byteLength:2,components:1};case Ah:case Rh:return{byteLength:2,components:4};case Bi:case Ih:case _i:return{byteLength:4,components:1};case Wv:case $v:return{byteLength:4,components:3}}throw new Error(`THREE.TextureUtils: Unknown texture type ${n}.`)}typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:"187"}}));typeof window<"u"&&(window.__THREE__?ke("WARNING: Multiple instances of Three.js being imported."):window.__THREE__="187");function jw(){let n=null,e=!1,t=null,i=null;function r(s,o){i=n.requestAnimationFrame(r),t(s,o)}return{start:function(){e!==!0&&t!==null&&n!==null&&(i=n.requestAnimationFrame(r),e=!0)},stop:function(){n!==null&&n.cancelAnimationFrame(i),e=!1},setAnimationLoop:function(s){t=s},setContext:function(s){n=s}}}function zO(n){let e=new WeakMap;function t(a,c){let l=a.array,u=a.usage,d=l.byteLength,f=n.createBuffer();n.bindBuffer(c,f),n.bufferData(c,l,u),a.onUploadCallback();let h;if(l instanceof Float32Array)h=n.FLOAT;else if(typeof Float16Array<"u"&&l instanceof Float16Array)h=n.HALF_FLOAT;else if(l instanceof Uint16Array)a.isFloat16BufferAttribute?h=n.HALF_FLOAT:h=n.UNSIGNED_SHORT;else if(l instanceof Int16Array)h=n.SHORT;else if(l instanceof Uint32Array)h=n.UNSIGNED_INT;else if(l instanceof Int32Array)h=n.INT;else if(l instanceof Int8Array)h=n.BYTE;else if(l instanceof Uint8Array)h=n.UNSIGNED_BYTE;else if(l instanceof Uint8ClampedArray)h=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+l);return{buffer:f,type:h,bytesPerElement:l.BYTES_PER_ELEMENT,version:a.version,size:d}}function i(a,c,l){let u=c.array,d=c.updateRanges;if(n.bindBuffer(l,a),d.length===0)n.bufferSubData(l,0,u);else{d.sort((h,g)=>h.start-g.start);let f=0;for(let h=1;h<d.length;h++){let g=d[f],E=d[h];E.start<=g.start+g.count+1?g.count=Math.max(g.count,E.start+E.count-g.start):(++f,d[f]=E)}d.length=f+1;for(let h=0,g=d.length;h<g;h++){let E=d[h];n.bufferSubData(l,E.start*u.BYTES_PER_ELEMENT,u,E.start,E.count)}c.clearUpdateRanges()}c.onUploadCallback()}function r(a){return a.isInterleavedBufferAttribute&&(a=a.data),e.get(a)}function s(a){a.isInterleavedBufferAttribute&&(a=a.data);let c=e.get(a);c&&(n.deleteBuffer(c.buffer),e.delete(a))}function o(a,c){if(a.isInterleavedBufferAttribute&&(a=a.data),a.isGLBufferAttribute){let u=e.get(a);(!u||u.version<a.version)&&e.set(a,{buffer:a.buffer,type:a.type,bytesPerElement:a.elementSize,version:a.version});return}let l=e.get(a);if(l===void 0)e.set(a,t(a,c));else if(l.version<a.version){if(l.size!==a.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");i(l.buffer,a,c),l.version=a.version}}return{get:r,remove:s,update:o}}var GO=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,jO=`#ifdef USE_ALPHAHASH
	const float ALPHA_HASH_SCALE = 0.05;
	float hash2D( vec2 value ) {
		return fract( 1.0e4 * sin( 17.0 * value.x + 0.1 * value.y ) * ( 0.1 + abs( sin( 13.0 * value.y + value.x ) ) ) );
	}
	float hash3D( vec3 value ) {
		return hash2D( vec2( hash2D( value.xy ), value.z ) );
	}
	float getAlphaHashThreshold( vec3 position ) {
		float maxDeriv = max(
			length( dFdx( position.xyz ) ),
			length( dFdy( position.xyz ) )
		);
		float pixScale = 1.0 / ( ALPHA_HASH_SCALE * maxDeriv );
		vec2 pixScales = vec2(
			exp2( floor( log2( pixScale ) ) ),
			exp2( ceil( log2( pixScale ) ) )
		);
		vec2 alpha = vec2(
			hash3D( floor( pixScales.x * position.xyz ) ),
			hash3D( floor( pixScales.y * position.xyz ) )
		);
		float lerpFactor = fract( log2( pixScale ) );
		float x = ( 1.0 - lerpFactor ) * alpha.x + lerpFactor * alpha.y;
		float a = min( lerpFactor, 1.0 - lerpFactor );
		vec3 cases = vec3(
			x * x / ( 2.0 * a * ( 1.0 - a ) ),
			( x - 0.5 * a ) / ( 1.0 - a ),
			1.0 - ( ( 1.0 - x ) * ( 1.0 - x ) / ( 2.0 * a * ( 1.0 - a ) ) )
		);
		float threshold = ( x < ( 1.0 - a ) )
			? ( ( x < a ) ? cases.x : cases.y )
			: cases.z;
		return clamp( threshold , 1.0e-6, 1.0 );
	}
#endif`,WO=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,$O=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,qO=`#ifdef USE_ALPHATEST
	#ifdef ALPHA_TO_COVERAGE
	diffuseColor.a = smoothstep( alphaTest, alphaTest + fwidth( diffuseColor.a ), diffuseColor.a );
	if ( diffuseColor.a == 0.0 ) discard;
	#else
	if ( diffuseColor.a < alphaTest ) discard;
	#endif
#endif`,XO=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,YO=`#ifdef USE_AOMAP
	float ambientOcclusion = ( texture2D( aoMap, vAoMapUv ).r - 1.0 ) * aoMapIntensity + 1.0;
	reflectedLight.indirectDiffuse *= ambientOcclusion;
	#if defined( USE_CLEARCOAT ) 
		clearcoatSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_SHEEN ) 
		sheenSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_ENVMAP ) && defined( STANDARD )
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		reflectedLight.indirectSpecular *= computeSpecularOcclusion( dotNV, ambientOcclusion, material.roughness );
	#endif
#endif`,ZO=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,KO=`#ifdef USE_BATCHING
	#if ! defined( GL_ANGLE_multi_draw )
	#define gl_DrawID _gl_DrawID
	uniform int _gl_DrawID;
	#endif
	uniform highp sampler2D batchingTexture;
	uniform highp usampler2D batchingIdTexture;
	mat4 getBatchingMatrix( const in float i ) {
		int size = textureSize( batchingTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( batchingTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( batchingTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( batchingTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( batchingTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
	float getIndirectIndex( const in int i ) {
		int size = textureSize( batchingIdTexture, 0 ).x;
		int x = i % size;
		int y = i / size;
		return float( texelFetch( batchingIdTexture, ivec2( x, y ), 0 ).r );
	}
#endif
#ifdef USE_BATCHING_COLOR
	uniform sampler2D batchingColorTexture;
	vec4 getBatchingColor( const in float i ) {
		int size = textureSize( batchingColorTexture, 0 ).x;
		int j = int( i );
		int x = j % size;
		int y = j / size;
		return texelFetch( batchingColorTexture, ivec2( x, y ), 0 );
	}
#endif`,JO=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( getIndirectIndex( gl_DrawID ) );
#endif`,QO=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,eL=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,tL=`float G_BlinnPhong_Implicit( ) {
	return 0.25;
}
float D_BlinnPhong( const in float shininess, const in float dotNH ) {
	return RECIPROCAL_PI * ( shininess * 0.5 + 1.0 ) * pow( dotNH, shininess );
}
vec3 BRDF_BlinnPhong( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in vec3 specularColor, const in float shininess ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( specularColor, 1.0, dotVH );
	float G = G_BlinnPhong_Implicit( );
	float D = D_BlinnPhong( shininess, dotNH );
	return F * ( G * D );
} // validated`,nL=`#ifdef USE_IRIDESCENCE
	const mat3 XYZ_TO_REC709 = mat3(
		 3.2404542, -0.9692660,  0.0556434,
		-1.5371385,  1.8760108, -0.2040259,
		-0.4985314,  0.0415560,  1.0572252
	);
	vec3 Fresnel0ToIor( vec3 fresnel0 ) {
		vec3 sqrtF0 = sqrt( fresnel0 );
		return ( vec3( 1.0 ) + sqrtF0 ) / ( vec3( 1.0 ) - sqrtF0 );
	}
	vec3 IorToFresnel0( vec3 transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - vec3( incidentIor ) ) / ( transmittedIor + vec3( incidentIor ) ) );
	}
	float IorToFresnel0( float transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - incidentIor ) / ( transmittedIor + incidentIor ));
	}
	vec3 evalSensitivity( float OPD, vec3 shift ) {
		float phase = 2.0 * PI * OPD * 1.0e-9;
		vec3 val = vec3( 5.4856e-13, 4.4201e-13, 5.2481e-13 );
		vec3 pos = vec3( 1.6810e+06, 1.7953e+06, 2.2084e+06 );
		vec3 var = vec3( 4.3278e+09, 9.3046e+09, 6.6121e+09 );
		vec3 xyz = val * sqrt( 2.0 * PI * var ) * cos( pos * phase + shift ) * exp( - pow2( phase ) * var );
		xyz.x += 9.7470e-14 * sqrt( 2.0 * PI * 4.5282e+09 ) * cos( 2.2399e+06 * phase + shift[ 0 ] ) * exp( - 4.5282e+09 * pow2( phase ) );
		xyz /= 1.0685e-7;
		vec3 rgb = XYZ_TO_REC709 * xyz;
		return rgb;
	}
	vec3 evalIridescence( float outsideIOR, float eta2, float cosTheta1, float thinFilmThickness, vec3 baseF0 ) {
		vec3 I;
		float iridescenceIOR = mix( outsideIOR, eta2, smoothstep( 0.0, 0.03, thinFilmThickness ) );
		float sinTheta2Sq = pow2( outsideIOR / iridescenceIOR ) * ( 1.0 - pow2( cosTheta1 ) );
		float cosTheta2Sq = 1.0 - sinTheta2Sq;
		if ( cosTheta2Sq < 0.0 ) {
			return vec3( 1.0 );
		}
		float cosTheta2 = sqrt( cosTheta2Sq );
		float R0 = IorToFresnel0( iridescenceIOR, outsideIOR );
		float R12 = F_Schlick( R0, 1.0, cosTheta1 );
		float T121 = 1.0 - R12;
		float phi12 = 0.0;
		if ( iridescenceIOR < outsideIOR ) phi12 = PI;
		float phi21 = PI - phi12;
		vec3 baseIOR = Fresnel0ToIor( clamp( baseF0, 0.0, 0.9999 ) );		vec3 R1 = IorToFresnel0( baseIOR, iridescenceIOR );
		vec3 R23 = F_Schlick( R1, 1.0, cosTheta2 );
		vec3 phi23 = vec3( 0.0 );
		if ( baseIOR[ 0 ] < iridescenceIOR ) phi23[ 0 ] = PI;
		if ( baseIOR[ 1 ] < iridescenceIOR ) phi23[ 1 ] = PI;
		if ( baseIOR[ 2 ] < iridescenceIOR ) phi23[ 2 ] = PI;
		float OPD = 2.0 * iridescenceIOR * thinFilmThickness * cosTheta2;
		vec3 phi = vec3( phi21 ) + phi23;
		vec3 R123 = clamp( R12 * R23, 1e-5, 0.9999 );
		vec3 r123 = sqrt( R123 );
		vec3 Rs = pow2( T121 ) * R23 / ( vec3( 1.0 ) - R123 );
		vec3 C0 = R12 + Rs;
		I = C0;
		vec3 Cm = Rs - T121;
		for ( int m = 1; m <= 2; ++ m ) {
			Cm *= r123;
			vec3 Sm = 2.0 * evalSensitivity( float( m ) * OPD, float( m ) * phi );
			I += Cm * Sm;
		}
		return max( I, vec3( 0.0 ) );
	}
#endif`,iL=`#ifdef USE_BUMPMAP
	uniform sampler2D bumpMap;
	uniform float bumpScale;
	vec2 dHdxy_fwd() {
		vec2 dSTdx = dFdx( vBumpMapUv );
		vec2 dSTdy = dFdy( vBumpMapUv );
		float Hll = bumpScale * texture2D( bumpMap, vBumpMapUv ).x;
		float dBx = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdx ).x - Hll;
		float dBy = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdy ).x - Hll;
		return vec2( dBx, dBy );
	}
	vec3 perturbNormalArb( vec3 surf_pos, vec3 surf_norm, vec2 dHdxy, float faceDirection ) {
		vec3 vSigmaX = normalize( dFdx( surf_pos.xyz ) );
		vec3 vSigmaY = normalize( dFdy( surf_pos.xyz ) );
		vec3 vN = surf_norm;
		vec3 R1 = cross( vSigmaY, vN );
		vec3 R2 = cross( vN, vSigmaX );
		float fDet = dot( vSigmaX, R1 ) * faceDirection;
		vec3 vGrad = sign( fDet ) * ( dHdxy.x * R1 + dHdxy.y * R2 );
		return normalize( abs( fDet ) * surf_norm - vGrad );
	}
#endif`,rL=`#if NUM_CLIPPING_PLANES > 0
	vec4 plane;
	#ifdef ALPHA_TO_COVERAGE
		float distanceToPlane, distanceGradient;
		float clipOpacity = 1.0;
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
			distanceGradient = fwidth( distanceToPlane ) / 2.0;
			clipOpacity *= smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			if ( clipOpacity == 0.0 ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			float unionClipOpacity = 1.0;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
				distanceGradient = fwidth( distanceToPlane ) / 2.0;
				unionClipOpacity *= 1.0 - smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			}
			#pragma unroll_loop_end
			clipOpacity *= 1.0 - unionClipOpacity;
		#endif
		diffuseColor.a *= clipOpacity;
		if ( diffuseColor.a == 0.0 ) discard;
	#else
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			if ( dot( vClipPosition, plane.xyz ) > plane.w ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			bool clipped = true;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				clipped = ( dot( vClipPosition, plane.xyz ) > plane.w ) && clipped;
			}
			#pragma unroll_loop_end
			if ( clipped ) discard;
		#endif
	#endif
#endif`,sL=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,oL=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,aL=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,cL=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#endif`,lL=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#endif`,uL=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	varying vec4 vColor;
#endif`,dL=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	vColor = vec4( 1.0 );
#endif
#ifdef USE_COLOR_ALPHA
	vColor *= color;
#elif defined( USE_COLOR )
	vColor.rgb *= color;
#endif
#ifdef USE_INSTANCING_COLOR
	vColor.rgb *= instanceColor.rgb;
#endif
#ifdef USE_BATCHING_COLOR
	vColor *= getBatchingColor( getIndirectIndex( gl_DrawID ) );
#endif`,fL=`#define PI 3.141592653589793
#define PI2 6.283185307179586
#define PI_HALF 1.5707963267948966
#define RECIPROCAL_PI 0.3183098861837907
#define RECIPROCAL_PI2 0.15915494309189535
#define EPSILON 1e-6
#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
#define whiteComplement( a ) ( 1.0 - saturate( a ) )
float pow2( const in float x ) { return x*x; }
vec3 pow2( const in vec3 x ) { return x*x; }
float pow3( const in float x ) { return x*x*x; }
float pow4( const in float x ) { float x2 = x*x; return x2*x2; }
float max3( const in vec3 v ) { return max( max( v.x, v.y ), v.z ); }
float average( const in vec3 v ) { return dot( v, vec3( 0.3333333 ) ); }
highp float rand( const in vec2 uv ) {
	const highp float a = 12.9898, b = 78.233, c = 43758.5453;
	highp float dt = dot( uv.xy, vec2( a,b ) ), sn = mod( dt, PI );
	return fract( sin( sn ) * c );
}
#ifdef HIGH_PRECISION
	float precisionSafeLength( vec3 v ) { return length( v ); }
#else
	float precisionSafeLength( vec3 v ) {
		float maxComponent = max3( abs( v ) );
		return length( v / maxComponent ) * maxComponent;
	}
#endif
struct IncidentLight {
	vec3 color;
	vec3 direction;
	bool visible;
};
struct ReflectedLight {
	vec3 directDiffuse;
	vec3 directSpecular;
	vec3 indirectDiffuse;
	vec3 indirectSpecular;
};
#ifdef USE_ALPHAHASH
	varying vec3 vPosition;
#endif
vec3 transformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );
}
#define inverseTransformDirection transformDirectionByInverseViewMatrix
vec3 transformNormalByInverseViewMatrix( in vec3 normal, in mat4 viewMatrix ) {
	return normalize( ( vec4( normal, 0.0 ) * viewMatrix ).xyz );
}
vec3 transformDirectionByInverseViewMatrix( in vec3 dir, in mat4 viewMatrix ) {
	return normalize( ( vec4( dir, 0.0 ) * viewMatrix ).xyz );
}
bool isPerspectiveMatrix( mat4 m ) {
	return m[ 2 ][ 3 ] == - 1.0;
}
vec2 equirectUv( in vec3 dir ) {
	float u = atan( dir.z, dir.x ) * RECIPROCAL_PI2 + 0.5;
	float v = asin( clamp( dir.y, - 1.0, 1.0 ) ) * RECIPROCAL_PI + 0.5;
	return vec2( u, v );
}
vec3 BRDF_Lambert( const in vec3 diffuseColor ) {
	return RECIPROCAL_PI * diffuseColor;
}
vec3 F_Schlick( const in vec3 f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
}
float F_Schlick( const in float f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
} // validated`,hL=`vec3 transformedNormal = objectNormal;
#ifdef USE_TANGENT
	vec3 transformedTangent = objectTangent;
#endif
#ifdef USE_BATCHING
	mat3 bm = mat3( batchingMatrix );
	transformedNormal /= vec3( dot( bm[ 0 ], bm[ 0 ] ), dot( bm[ 1 ], bm[ 1 ] ), dot( bm[ 2 ], bm[ 2 ] ) );
	transformedNormal = bm * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = bm * transformedTangent;
	#endif
#endif
#ifdef USE_INSTANCING
	mat3 im = mat3( instanceMatrix );
	transformedNormal /= vec3( dot( im[ 0 ], im[ 0 ] ), dot( im[ 1 ], im[ 1 ] ), dot( im[ 2 ], im[ 2 ] ) );
	transformedNormal = im * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = im * transformedTangent;
	#endif
#endif
transformedNormal = normalMatrix * transformedNormal;
#ifdef FLIP_SIDED
	transformedNormal = - transformedNormal;
#endif
#ifdef USE_TANGENT
	transformedTangent = ( modelViewMatrix * vec4( transformedTangent, 0.0 ) ).xyz;
#endif`,pL=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,mL=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,gL=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	#ifdef DECODE_VIDEO_TEXTURE_EMISSIVE
		emissiveColor = sRGBTransferEOTF( emissiveColor );
	#endif
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,yL=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,vL="gl_FragColor = linearToOutputTexel( gl_FragColor );",_L=`vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferEOTF( in vec4 value ) {
	return vec4( mix( pow( value.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), value.rgb * 0.0773993808, vec3( lessThanEqual( value.rgb, vec3( 0.04045 ) ) ) ), value.a );
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}`,EL=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vec3 cameraToFrag;
		if ( isOrthographic ) {
			cameraToFrag = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToFrag = normalize( vWorldPosition - cameraPosition );
		}
		vec3 worldNormal = transformNormalByInverseViewMatrix( normal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vec3 reflectVec = reflect( cameraToFrag, worldNormal );
		#else
			vec3 reflectVec = refract( cameraToFrag, worldNormal, refractionRatio );
		#endif
	#else
		vec3 reflectVec = vReflect;
	#endif
	#ifdef ENVMAP_TYPE_CUBE
		vec4 envColor = textureCube( envMap, envMapRotation * reflectVec );
		#ifdef ENVMAP_BLENDING_MULTIPLY
			outgoingLight = mix( outgoingLight, outgoingLight * envColor.xyz, specularStrength * reflectivity );
		#elif defined( ENVMAP_BLENDING_MIX )
			outgoingLight = mix( outgoingLight, envColor.xyz, specularStrength * reflectivity );
		#elif defined( ENVMAP_BLENDING_ADD )
			outgoingLight += envColor.xyz * specularStrength * reflectivity;
		#endif
	#endif
#endif`,xL=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform mat3 envMapRotation;
	uniform samplerCube envMap;
	#ifdef ENVMAP_TYPE_PMREM
		float roughnessToMip( const in float roughness ) {
			float r = clamp( roughness, 0.0, 1.0 );
			return ENVMAP_MAX_LOD * r * ( 2.0 - r );
		}
	#endif
#endif`,SL=`#ifdef USE_ENVMAP
	uniform float reflectivity;
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		varying vec3 vWorldPosition;
		uniform float refractionRatio;
	#else
		varying vec3 vReflect;
	#endif
#endif`,ML=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,bL=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vWorldPosition = worldPosition.xyz;
	#else
		vec3 cameraToVertex;
		if ( isOrthographic ) {
			cameraToVertex = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToVertex = normalize( worldPosition.xyz - cameraPosition );
		}
		vec3 worldNormal = transformNormalByInverseViewMatrix( transformedNormal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vReflect = reflect( cameraToVertex, worldNormal );
		#else
			vReflect = refract( cameraToVertex, worldNormal, refractionRatio );
		#endif
	#endif
#endif`,wL=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,TL=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,CL=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,DL=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,IL=`#ifdef USE_GRADIENTMAP
	uniform sampler2D gradientMap;
#endif
vec3 getGradientIrradiance( vec3 normal, vec3 lightDirection ) {
	float dotNL = dot( normal, lightDirection );
	vec2 coord = vec2( dotNL * 0.5 + 0.5, 0.0 );
	#ifdef USE_GRADIENTMAP
		return vec3( texture2D( gradientMap, coord ).r );
	#else
		vec2 fw = fwidth( coord ) * 0.5;
		return mix( vec3( 0.7 ), vec3( 1.0 ), smoothstep( 0.7 - fw.x, 0.7 + fw.x, coord.x ) );
	#endif
}`,AL=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,RL=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,NL=`varying vec3 vViewPosition;
struct LambertMaterial {
	vec3 diffuseColor;
	float specularStrength;
};
void RE_Direct_Lambert( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Lambert( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Lambert
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,PL=`uniform bool receiveShadow;
uniform vec3 ambientLightColor;
#if defined( USE_LIGHT_PROBES )
	uniform vec3 lightProbe[ 9 ];
#endif
vec3 shGetIrradianceAt( in vec3 normal, in vec3 shCoefficients[ 9 ] ) {
	float x = normal.x, y = normal.y, z = normal.z;
	vec3 result = shCoefficients[ 0 ] * 0.886227;
	result += shCoefficients[ 1 ] * 2.0 * 0.511664 * y;
	result += shCoefficients[ 2 ] * 2.0 * 0.511664 * z;
	result += shCoefficients[ 3 ] * 2.0 * 0.511664 * x;
	result += shCoefficients[ 4 ] * 2.0 * 0.429043 * x * y;
	result += shCoefficients[ 5 ] * 2.0 * 0.429043 * y * z;
	result += shCoefficients[ 6 ] * ( 0.743125 * z * z - 0.247708 );
	result += shCoefficients[ 7 ] * 2.0 * 0.429043 * x * z;
	result += shCoefficients[ 8 ] * 0.429043 * ( x * x - y * y );
	return result;
}
vec3 getLightProbeIrradiance( const in vec3 lightProbe[ 9 ], const in vec3 normal ) {
	vec3 worldNormal = transformNormalByInverseViewMatrix( normal, viewMatrix );
	vec3 irradiance = shGetIrradianceAt( worldNormal, lightProbe );
	return irradiance;
}
vec3 getAmbientLightIrradiance( const in vec3 ambientLightColor ) {
	vec3 irradiance = ambientLightColor;
	return irradiance;
}
float getDistanceAttenuation( const in float lightDistance, const in float cutoffDistance, const in float decayExponent ) {
	float distanceFalloff = 1.0 / max( pow( lightDistance, decayExponent ), 0.01 );
	if ( cutoffDistance > 0.0 ) {
		distanceFalloff *= pow2( saturate( 1.0 - pow4( lightDistance / cutoffDistance ) ) );
	}
	return distanceFalloff;
}
float getSpotAttenuation( const in float coneCosine, const in float penumbraCosine, const in float angleCosine ) {
	return smoothstep( coneCosine, penumbraCosine, angleCosine );
}
#if NUM_SUN_LIGHTS > 0
	struct SunLight {
		vec3 direction;
		vec3 color;
	};
	uniform SunLight sunLights[ NUM_SUN_LIGHTS ];
	void getSunLightInfo( const in SunLight sunLight, out IncidentLight light ) {
		light.color = sunLight.color;
		light.direction = sunLight.direction;
		light.visible = true;
	}
#endif
#if NUM_DIR_LIGHTS > 0
	struct DirectionalLight {
		vec3 direction;
		vec3 color;
	};
	uniform DirectionalLight directionalLights[ NUM_DIR_LIGHTS ];
	void getDirectionalLightInfo( const in DirectionalLight directionalLight, out IncidentLight light ) {
		light.color = directionalLight.color;
		light.direction = directionalLight.direction;
		light.visible = true;
	}
#endif
#if NUM_POINT_LIGHTS > 0
	struct PointLight {
		vec3 position;
		vec3 color;
		float distance;
		float decay;
	};
	uniform PointLight pointLights[ NUM_POINT_LIGHTS ];
	void getPointLightInfo( const in PointLight pointLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = pointLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float lightDistance = length( lVector );
		light.color = pointLight.color;
		light.color *= getDistanceAttenuation( lightDistance, pointLight.distance, pointLight.decay );
		light.visible = ( light.color != vec3( 0.0 ) );
	}
#endif
#if NUM_SPOT_LIGHTS > 0
	struct SpotLight {
		vec3 position;
		vec3 direction;
		vec3 color;
		float distance;
		float decay;
		float coneCos;
		float penumbraCos;
	};
	uniform SpotLight spotLights[ NUM_SPOT_LIGHTS ];
	void getSpotLightInfo( const in SpotLight spotLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = spotLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float angleCos = dot( light.direction, spotLight.direction );
		float spotAttenuation = getSpotAttenuation( spotLight.coneCos, spotLight.penumbraCos, angleCos );
		if ( spotAttenuation > 0.0 ) {
			float lightDistance = length( lVector );
			light.color = spotLight.color * spotAttenuation;
			light.color *= getDistanceAttenuation( lightDistance, spotLight.distance, spotLight.decay );
			light.visible = ( light.color != vec3( 0.0 ) );
		} else {
			light.color = vec3( 0.0 );
			light.visible = false;
		}
	}
#endif
#if NUM_RECT_AREA_LIGHTS > 0
	struct RectAreaLight {
		vec3 color;
		vec3 position;
		vec3 halfWidth;
		vec3 halfHeight;
	};
	uniform sampler2D ltc_1;	uniform sampler2D ltc_2;
	uniform RectAreaLight rectAreaLights[ NUM_RECT_AREA_LIGHTS ];
#endif
#if NUM_HEMI_LIGHTS > 0
	struct HemisphereLight {
		vec3 direction;
		vec3 skyColor;
		vec3 groundColor;
	};
	uniform HemisphereLight hemisphereLights[ NUM_HEMI_LIGHTS ];
	vec3 getHemisphereLightIrradiance( const in HemisphereLight hemiLight, const in vec3 normal ) {
		float dotNL = dot( normal, hemiLight.direction );
		float hemiDiffuseWeight = 0.5 * dotNL + 0.5;
		vec3 irradiance = mix( hemiLight.groundColor, hemiLight.skyColor, hemiDiffuseWeight );
		return irradiance;
	}
#endif
#include <lightprobes_pars_fragment>`,OL=`#ifdef USE_ENVMAP
	vec3 getIBLIrradiance( const in vec3 normal ) {
		#ifdef ENVMAP_TYPE_PMREM
			vec3 worldNormal = transformNormalByInverseViewMatrix( normal, viewMatrix );
			vec4 envMapColor = textureLod( envMap, envMapRotation * worldNormal, ENVMAP_MAX_LOD );
			return PI * envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	vec3 getIBLRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness ) {
		#ifdef ENVMAP_TYPE_PMREM
			vec3 reflectVec = reflect( - viewDir, normal );
			reflectVec = normalize( mix( reflectVec, normal, pow4( roughness ) ) );
			reflectVec = transformDirectionByInverseViewMatrix( reflectVec, viewMatrix );
			vec4 envMapColor = textureLod( envMap, envMapRotation * reflectVec, roughnessToMip( roughness ) );
			return envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	#ifdef USE_RETROREFLECTION
		vec3 getIBLRetroRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness ) {
			#ifdef ENVMAP_TYPE_PMREM
				vec3 retroVec = normalize( mix( viewDir, normal, pow4( roughness ) ) );
				retroVec = transformDirectionByInverseViewMatrix( retroVec, viewMatrix );
				vec4 envMapColor = textureLod( envMap, envMapRotation * retroVec, roughnessToMip( roughness ) );
				return envMapColor.rgb * envMapIntensity;
			#else
				return vec3( 0.0 );
			#endif
		}
	#endif
	#ifdef USE_ANISOTROPY
		vec3 getIBLAnisotropyRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness, const in vec3 bitangent, const in float anisotropy ) {
			#ifdef ENVMAP_TYPE_PMREM
				vec3 bentNormal = cross( bitangent, viewDir );
				bentNormal = normalize( cross( bentNormal, bitangent ) );
				bentNormal = normalize( mix( bentNormal, normal, pow2( pow2( 1.0 - anisotropy * ( 1.0 - roughness ) ) ) ) );
				return getIBLRadiance( viewDir, bentNormal, roughness );
			#else
				return vec3( 0.0 );
			#endif
		}
		#ifdef USE_RETROREFLECTION
			vec3 getIBLAnisotropyRetroRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness, const in vec3 bitangent, const in float anisotropy ) {
				#ifdef ENVMAP_TYPE_PMREM
					vec3 bentNormal = cross( bitangent, viewDir );
					bentNormal = normalize( cross( bentNormal, bitangent ) );
					bentNormal = normalize( mix( bentNormal, normal, pow2( pow2( 1.0 - anisotropy * ( 1.0 - roughness ) ) ) ) );
					return getIBLRetroRadiance( viewDir, bentNormal, roughness );
				#else
					return vec3( 0.0 );
				#endif
			}
		#endif
	#endif
#endif`,LL=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,FL=`varying vec3 vViewPosition;
struct ToonMaterial {
	vec3 diffuseColor;
};
void RE_Direct_Toon( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 irradiance = getGradientIrradiance( geometryNormal, directLight.direction ) * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Toon( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Toon
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,kL=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,UL=`varying vec3 vViewPosition;
struct BlinnPhongMaterial {
	vec3 diffuseColor;
	vec3 specularColor;
	float specularShininess;
	float specularStrength;
};
void RE_Direct_BlinnPhong( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
	reflectedLight.directSpecular += irradiance * BRDF_BlinnPhong( directLight.direction, geometryViewDir, geometryNormal, material.specularColor, material.specularShininess ) * material.specularStrength;
}
void RE_IndirectDiffuse_BlinnPhong( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_BlinnPhong
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,BL=`PhysicalMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.diffuseContribution = diffuseColor.rgb * ( 1.0 - metalnessFactor );
material.metalness = metalnessFactor;
vec3 dxy = max( abs( dFdx( nonPerturbedNormal ) ), abs( dFdy( nonPerturbedNormal ) ) );
float geometryRoughness = max( max( dxy.x, dxy.y ), dxy.z );
material.roughness = max( roughnessFactor, 0.045 );
material.roughness += geometryRoughness;
material.roughness = min( material.roughness, 1.0 );
#ifdef USE_DIFFUSE_ROUGHNESS
	float diffuseRoughnessFactor = diffuseRoughness;
	#ifdef USE_DIFFUSE_ROUGHNESSMAP
		diffuseRoughnessFactor *= texture2D( diffuseRoughnessMap, vDiffuseRoughnessMapUv ).r;
	#endif
	material.diffuseRoughness = saturate( diffuseRoughnessFactor );
#endif
#ifdef IOR
	material.ior = ior;
	#ifdef USE_SPECULAR
		float specularIntensityFactor = specularIntensity;
		vec3 specularColorFactor = specularColor;
		#ifdef USE_SPECULAR_COLORMAP
			specularColorFactor *= texture2D( specularColorMap, vSpecularColorMapUv ).rgb;
		#endif
		#ifdef USE_SPECULAR_INTENSITYMAP
			specularIntensityFactor *= texture2D( specularIntensityMap, vSpecularIntensityMapUv ).a;
		#endif
		material.specularF90 = mix( specularIntensityFactor, 1.0, metalnessFactor );
	#else
		float specularIntensityFactor = 1.0;
		vec3 specularColorFactor = vec3( 1.0 );
		material.specularF90 = 1.0;
	#endif
	material.specularColor = min( pow2( ( material.ior - 1.0 ) / ( material.ior + 1.0 ) ) * specularColorFactor, vec3( 1.0 ) ) * specularIntensityFactor;
	material.specularColorBlended = mix( material.specularColor, diffuseColor.rgb, metalnessFactor );
#else
	material.specularColor = vec3( 0.04 );
	material.specularColorBlended = mix( material.specularColor, diffuseColor.rgb, metalnessFactor );
	material.specularF90 = 1.0;
#endif
#ifdef USE_CLEARCOAT
	material.clearcoat = clearcoat;
	material.clearcoatRoughness = clearcoatRoughness;
	material.clearcoatF0 = vec3( 0.04 );
	material.clearcoatF90 = 1.0;
	#ifdef USE_CLEARCOATMAP
		material.clearcoat *= texture2D( clearcoatMap, vClearcoatMapUv ).x;
	#endif
	#ifdef USE_CLEARCOAT_ROUGHNESSMAP
		material.clearcoatRoughness *= texture2D( clearcoatRoughnessMap, vClearcoatRoughnessMapUv ).y;
	#endif
	material.clearcoat = saturate( material.clearcoat );	material.clearcoatRoughness = max( material.clearcoatRoughness, 0.045 );
	material.clearcoatRoughness += geometryRoughness;
	material.clearcoatRoughness = min( material.clearcoatRoughness, 1.0 );
#endif
#ifdef USE_DISPERSION
	material.dispersion = dispersion;
#endif
#ifdef USE_RETROREFLECTION
	material.retroreflectivity = retroreflectivity;
#endif
#ifdef USE_IRIDESCENCE
	material.iridescence = iridescence;
	material.iridescenceIOR = iridescenceIOR;
	#ifdef USE_IRIDESCENCEMAP
		material.iridescence *= texture2D( iridescenceMap, vIridescenceMapUv ).r;
	#endif
	#ifdef USE_IRIDESCENCE_THICKNESSMAP
		material.iridescenceThickness = (iridescenceThicknessMaximum - iridescenceThicknessMinimum) * texture2D( iridescenceThicknessMap, vIridescenceThicknessMapUv ).g + iridescenceThicknessMinimum;
	#else
		material.iridescenceThickness = iridescenceThicknessMaximum;
	#endif
#endif
#ifdef USE_SHEEN
	material.sheenColor = sheenColor;
	#ifdef USE_SHEEN_COLORMAP
		material.sheenColor *= texture2D( sheenColorMap, vSheenColorMapUv ).rgb;
	#endif
	material.sheenRoughness = clamp( sheenRoughness, 0.0001, 1.0 );
	#ifdef USE_SHEEN_ROUGHNESSMAP
		material.sheenRoughness *= texture2D( sheenRoughnessMap, vSheenRoughnessMapUv ).a;
	#endif
#endif
#ifdef USE_ANISOTROPY
	#ifdef USE_ANISOTROPYMAP
		mat2 anisotropyMat = mat2( anisotropyVector.x, anisotropyVector.y, - anisotropyVector.y, anisotropyVector.x );
		vec3 anisotropyPolar = texture2D( anisotropyMap, vAnisotropyMapUv ).rgb;
		vec2 anisotropyV = anisotropyMat * normalize( 2.0 * anisotropyPolar.rg - vec2( 1.0 ) ) * anisotropyPolar.b;
	#else
		vec2 anisotropyV = anisotropyVector;
	#endif
	material.anisotropy = length( anisotropyV );
	if( material.anisotropy == 0.0 ) {
		anisotropyV = vec2( 1.0, 0.0 );
	} else {
		anisotropyV /= material.anisotropy;
		material.anisotropy = saturate( material.anisotropy );
	}
	material.alphaT = mix( pow2( material.roughness ), 1.0, pow2( material.anisotropy ) );
	material.anisotropyT = tbn[ 0 ] * anisotropyV.x + tbn[ 1 ] * anisotropyV.y;
	material.anisotropyB = tbn[ 1 ] * anisotropyV.x - tbn[ 0 ] * anisotropyV.y;
#endif`,HL=`uniform sampler2D dfgLUT;
struct PhysicalMaterial {
	vec3 diffuseColor;
	vec3 diffuseContribution;
	vec3 specularColor;
	vec3 specularColorBlended;
	float roughness;
	float metalness;
	float specularF90;
	float dispersion;
	vec2 dfg;
	vec3 multiScatteringCompensation;
	#ifdef USE_DIFFUSE_ROUGHNESS
		float diffuseRoughness;
	#endif
	#ifdef USE_RETROREFLECTION
		float retroreflectivity;
	#endif
	#ifdef USE_CLEARCOAT
		float clearcoat;
		float clearcoatRoughness;
		vec3 clearcoatF0;
		float clearcoatF90;
	#endif
	#ifdef USE_IRIDESCENCE
		float iridescence;
		float iridescenceIOR;
		float iridescenceThickness;
		vec3 iridescenceFresnel;
		vec3 iridescenceF0Dielectric;
		vec3 iridescenceF0Metallic;
	#endif
	#ifdef USE_SHEEN
		vec3 sheenColor;
		float sheenRoughness;
	#endif
	#ifdef IOR
		float ior;
	#endif
	#ifdef USE_TRANSMISSION
		float transmission;
		float transmissionAlpha;
		float thickness;
		float attenuationDistance;
		vec3 attenuationColor;
	#endif
	#ifdef USE_ANISOTROPY
		float anisotropy;
		float alphaT;
		vec3 anisotropyT;
		vec3 anisotropyB;
	#endif
};
vec3 clearcoatSpecularDirect = vec3( 0.0 );
vec3 clearcoatSpecularIndirect = vec3( 0.0 );
vec3 sheenSpecularDirect = vec3( 0.0 );
vec3 sheenSpecularIndirect = vec3(0.0 );
vec3 Schlick_to_F0( const in vec3 f, const in float f90, const in float dotVH ) {
    float x = clamp( 1.0 - dotVH, 0.0, 1.0 );
    float x2 = x * x;
    float x5 = clamp( x * x2 * x2, 0.0, 0.9999 );
    return ( f - vec3( f90 ) * x5 ) / ( 1.0 - x5 );
}
#ifdef USE_DIFFUSE_ROUGHNESS
	const float EON_EPSILON = 1e-7;
	float FON_DirectionalAlbedo( const in float mu, const in float roughness, const in float A ) {
		float muComp = 1.0 - mu;
		float gOverPi = muComp * ( 0.0571085289 + muComp * ( 0.491881867 + muComp * ( - 0.332181442 + muComp * 0.0714429953 ) ) );
		return A * ( 1.0 + roughness * gOverPi );
	}
	vec3 BRDF_EON( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in vec3 diffuseColor, const in float roughness ) {
		vec3 rho = saturate( diffuseColor );
		if ( roughness <= EON_EPSILON ) return BRDF_Lambert( rho );
		float dotNL = saturate( dot( normal, lightDir ) );
		float dotNV = saturate( dot( normal, viewDir ) );
		float s = dot( lightDir, viewDir ) - dotNL * dotNV;
		float sOverT = ( s > 0.0 ) ? s / max( max( dotNL, dotNV ), EON_EPSILON ) : s;
		float A = 1.0 / ( 1.0 + ( 0.5 - 2.0 / ( 3.0 * PI ) ) * roughness );
		vec3 singleScatter = rho * RECIPROCAL_PI * A * ( 1.0 + roughness * sOverT );
		float averageAlbedo = A * ( 1.0 + ( 2.0 / 3.0 - 28.0 / ( 15.0 * PI ) ) * roughness );
		float albedoV = FON_DirectionalAlbedo( dotNV, roughness, A );
		float albedoL = FON_DirectionalAlbedo( dotNL, roughness, A );
		vec3 rhoMultiScatter = rho * rho * averageAlbedo / max( vec3( EON_EPSILON ), vec3( 1.0 ) - rho * ( 1.0 - averageAlbedo ) );
		vec3 multiScatter = rhoMultiScatter * RECIPROCAL_PI
			* max( EON_EPSILON, 1.0 - albedoV )
			* max( EON_EPSILON, 1.0 - albedoL )
			/ max( EON_EPSILON, 1.0 - averageAlbedo );
		return singleScatter + multiScatter;
	}
	vec3 EON_DirectionalAlbedo( const in vec3 diffuseColor, const in float roughness, const in float dotNV ) {
		vec3 rho = saturate( diffuseColor );
		if ( roughness <= EON_EPSILON ) return rho;
		float A = 1.0 / ( 1.0 + ( 0.5 - 2.0 / ( 3.0 * PI ) ) * roughness );
		float directionalAlbedo = FON_DirectionalAlbedo( dotNV, roughness, A );
		float averageAlbedo = A * ( 1.0 + ( 2.0 / 3.0 - 28.0 / ( 15.0 * PI ) ) * roughness );
		vec3 rhoMultiScatter = rho * rho * averageAlbedo / max( vec3( EON_EPSILON ), vec3( 1.0 ) - rho * ( 1.0 - averageAlbedo ) );
		return rho * directionalAlbedo + rhoMultiScatter * ( 1.0 - directionalAlbedo );
	}
#endif
float V_GGX_SmithCorrelated( const in float alpha, const in float dotNL, const in float dotNV ) {
	float a2 = pow2( alpha );
	float gv = dotNL * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNV ) );
	float gl = dotNV * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNL ) );
	return 0.5 / max( gv + gl, EPSILON );
}
float D_GGX( const in float alpha, const in float dotNH ) {
	float a2 = pow2( alpha );
	float denom = pow2( dotNH ) * ( a2 - 1.0 ) + 1.0;
	return RECIPROCAL_PI * a2 / pow2( denom );
}
#ifdef USE_ANISOTROPY
	float V_GGX_SmithCorrelated_Anisotropic( const in float alphaT, const in float alphaB, const in float dotTV, const in float dotBV, const in float dotTL, const in float dotBL, const in float dotNV, const in float dotNL ) {
		float gv = dotNL * length( vec3( alphaT * dotTV, alphaB * dotBV, dotNV ) );
		float gl = dotNV * length( vec3( alphaT * dotTL, alphaB * dotBL, dotNL ) );
		return 0.5 / max( gv + gl, EPSILON );
	}
	float D_GGX_Anisotropic( const in float alphaT, const in float alphaB, const in float dotNH, const in float dotTH, const in float dotBH ) {
		float a2 = alphaT * alphaB;
		highp vec3 v = vec3( alphaB * dotTH, alphaT * dotBH, a2 * dotNH );
		highp float v2 = dot( v, v );
		float w2 = a2 / v2;
		return RECIPROCAL_PI * a2 * pow2 ( w2 );
	}
#endif
#ifdef USE_CLEARCOAT
	vec3 BRDF_GGX_Clearcoat( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material) {
		vec3 f0 = material.clearcoatF0;
		float f90 = material.clearcoatF90;
		float roughness = max( material.clearcoatRoughness, 0.045 );
		float alpha = pow2( roughness );
		vec3 halfDir = normalize( lightDir + viewDir );
		float dotNL = saturate( dot( normal, lightDir ) );
		float dotNV = saturate( dot( normal, viewDir ) );
		float dotNH = saturate( dot( normal, halfDir ) );
		float dotVH = saturate( dot( viewDir, halfDir ) );
		vec3 F = F_Schlick( f0, f90, dotVH );
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
		return F * ( V * D );
	}
#endif
vec3 BRDF_GGX( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material ) {
	vec3 f0 = material.specularColorBlended;
	float f90 = material.specularF90;
	float roughness = max( material.roughness, 0.045 );
	float alpha = pow2( roughness );
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( f0, f90, dotVH );
	#ifdef USE_IRIDESCENCE
		F = mix( F, material.iridescenceFresnel, material.iridescence );
	#endif
	#ifdef USE_ANISOTROPY
		float dotTL = dot( material.anisotropyT, lightDir );
		float dotTV = dot( material.anisotropyT, viewDir );
		float dotTH = dot( material.anisotropyT, halfDir );
		float dotBL = dot( material.anisotropyB, lightDir );
		float dotBV = dot( material.anisotropyB, viewDir );
		float dotBH = dot( material.anisotropyB, halfDir );
		float alphaT = max( material.alphaT, alpha );
		float V = V_GGX_SmithCorrelated_Anisotropic( alphaT, alpha, dotTV, dotBV, dotTL, dotBL, dotNV, dotNL );
		float D = D_GGX_Anisotropic( alphaT, alpha, dotNH, dotTH, dotBH );
	#else
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
	#endif
	return F * ( V * D );
}
vec2 LTC_Uv( const in vec3 N, const in vec3 V, const in float roughness ) {
	const float LUT_SIZE = 64.0;
	const float LUT_SCALE = ( LUT_SIZE - 1.0 ) / LUT_SIZE;
	const float LUT_BIAS = 0.5 / LUT_SIZE;
	float dotNV = saturate( dot( N, V ) );
	vec2 uv = vec2( roughness, sqrt( 1.0 - dotNV ) );
	uv = uv * LUT_SCALE + LUT_BIAS;
	return uv;
}
float LTC_ClippedSphereFormFactor( const in vec3 f ) {
	float l = length( f );
	return max( ( l * l + f.z ) / ( l + 1.0 ), 0.0 );
}
vec3 LTC_EdgeVectorFormFactor( const in vec3 v1, const in vec3 v2 ) {
	float x = dot( v1, v2 );
	float y = abs( x );
	float a = 0.8543985 + ( 0.4965155 + 0.0145206 * y ) * y;
	float b = 3.4175940 + ( 4.1616724 + y ) * y;
	float v = a / b;
	float theta_sintheta = ( x > 0.0 ) ? v : 0.5 * inversesqrt( max( 1.0 - x * x, 1e-7 ) ) - v;
	return cross( v1, v2 ) * theta_sintheta;
}
vec3 LTC_Evaluate( const in vec3 N, const in vec3 V, const in vec3 P, const in mat3 mInv, const in vec3 rectCoords[ 4 ] ) {
	vec3 v1 = rectCoords[ 1 ] - rectCoords[ 0 ];
	vec3 v2 = rectCoords[ 3 ] - rectCoords[ 0 ];
	vec3 lightNormal = cross( v1, v2 );
	if( dot( lightNormal, P - rectCoords[ 0 ] ) < 0.0 ) return vec3( 0.0 );
	vec3 T1, T2;
	T1 = normalize( V - N * dot( V, N ) );
	T2 = - cross( N, T1 );
	mat3 mat = mInv * transpose( mat3( T1, T2, N ) );
	vec3 coords[ 4 ];
	coords[ 0 ] = mat * ( rectCoords[ 0 ] - P );
	coords[ 1 ] = mat * ( rectCoords[ 1 ] - P );
	coords[ 2 ] = mat * ( rectCoords[ 2 ] - P );
	coords[ 3 ] = mat * ( rectCoords[ 3 ] - P );
	coords[ 0 ] = normalize( coords[ 0 ] );
	coords[ 1 ] = normalize( coords[ 1 ] );
	coords[ 2 ] = normalize( coords[ 2 ] );
	coords[ 3 ] = normalize( coords[ 3 ] );
	vec3 vectorFormFactor = vec3( 0.0 );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 0 ], coords[ 1 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 1 ], coords[ 2 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 2 ], coords[ 3 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 3 ], coords[ 0 ] );
	float result = LTC_ClippedSphereFormFactor( vectorFormFactor );
	return vec3( result );
}
#if defined( USE_SHEEN )
float D_Charlie( float roughness, float dotNH ) {
	float alpha = pow2( roughness );
	float invAlpha = 1.0 / alpha;
	float cos2h = dotNH * dotNH;
	float sin2h = max( 1.0 - cos2h, 0.0078125 );
	return ( 2.0 + invAlpha ) * pow( sin2h, invAlpha * 0.5 ) / ( 2.0 * PI );
}
float V_Neubelt( float dotNV, float dotNL ) {
	return saturate( 1.0 / ( 4.0 * ( dotNL + dotNV - dotNL * dotNV ) ) );
}
vec3 BRDF_Sheen( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, vec3 sheenColor, const in float sheenRoughness ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float D = D_Charlie( sheenRoughness, dotNH );
	float V = V_Neubelt( dotNV, dotNL );
	return sheenColor * ( D * V );
}
#endif
float IBLSheenBRDF( const in vec3 normal, const in vec3 viewDir, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	float r2 = roughness * roughness;
	float rInv = 1.0 / ( roughness + 0.1 );
	float a = -1.9362 + 1.0678 * roughness + 0.4573 * r2 - 0.8469 * rInv;
	float b = -0.6014 + 0.5538 * roughness - 0.4670 * r2 - 0.1255 * rInv;
	float DG = exp( a * dotNV + b );
	return saturate( DG );
}
vec3 EnvironmentBRDF( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	vec2 fab = texture2D( dfgLUT, vec2( roughness, dotNV ) ).rg;
	return specularColor * fab.x + specularF90 * fab.y;
}
#ifdef USE_IRIDESCENCE
void computeMultiscatteringIridescence( const in vec2 fab, const in vec3 specularColor, const in float specularF90, const in float iridescence, const in vec3 iridescenceF0, inout vec3 singleScatter, inout vec3 multiScatter ) {
#else
void computeMultiscattering( const in vec2 fab, const in vec3 specularColor, const in float specularF90, inout vec3 singleScatter, inout vec3 multiScatter ) {
#endif
	#ifdef USE_IRIDESCENCE
		vec3 Fr = mix( specularColor, iridescenceF0, iridescence );
	#else
		vec3 Fr = specularColor;
	#endif
	vec3 FssEss = Fr * fab.x + specularF90 * fab.y;
	float Ess = fab.x + fab.y;
	float Ems = 1.0 - Ess;
	vec3 Favg = Fr + ( 1.0 - Fr ) * 0.047619;	vec3 Fms = FssEss * Favg / ( 1.0 - Ems * Favg );
	singleScatter += FssEss;
	multiScatter += Fms * Ems;
}
#if NUM_RECT_AREA_LIGHTS > 0
	void RE_Direct_RectArea_Physical( const in RectAreaLight rectAreaLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
		vec3 normal = geometryNormal;
		vec3 viewDir = geometryViewDir;
		vec3 position = geometryPosition;
		vec3 lightPos = rectAreaLight.position;
		vec3 halfWidth = rectAreaLight.halfWidth;
		vec3 halfHeight = rectAreaLight.halfHeight;
		vec3 lightColor = rectAreaLight.color;
		float roughness = material.roughness;
		vec3 rectCoords[ 4 ];
		rectCoords[ 0 ] = lightPos + halfWidth - halfHeight;		rectCoords[ 1 ] = lightPos - halfWidth - halfHeight;
		rectCoords[ 2 ] = lightPos - halfWidth + halfHeight;
		rectCoords[ 3 ] = lightPos + halfWidth + halfHeight;
		vec2 uv = LTC_Uv( normal, viewDir, roughness );
		vec4 t1 = texture2D( ltc_1, uv );
		vec4 t2 = texture2D( ltc_2, uv );
		mat3 mInv = mat3(
			vec3( t1.x, 0, t1.y ),
			vec3(    0, 1,    0 ),
			vec3( t1.z, 0, t1.w )
		);
		vec3 fresnel = ( material.specularColorBlended * t2.x + ( material.specularF90 - material.specularColorBlended ) * t2.y );
		reflectedLight.directSpecular += lightColor * fresnel * LTC_Evaluate( normal, viewDir, position, mInv, rectCoords );
		reflectedLight.directDiffuse += lightColor * material.diffuseContribution * LTC_Evaluate( normal, viewDir, position, mat3( 1.0 ), rectCoords );
		#ifdef USE_CLEARCOAT
			vec3 Ncc = geometryClearcoatNormal;
			vec2 uvClearcoat = LTC_Uv( Ncc, viewDir, material.clearcoatRoughness );
			vec4 t1Clearcoat = texture2D( ltc_1, uvClearcoat );
			vec4 t2Clearcoat = texture2D( ltc_2, uvClearcoat );
			mat3 mInvClearcoat = mat3(
				vec3( t1Clearcoat.x, 0, t1Clearcoat.y ),
				vec3(             0, 1,             0 ),
				vec3( t1Clearcoat.z, 0, t1Clearcoat.w )
			);
			vec3 fresnelClearcoat = material.clearcoatF0 * t2Clearcoat.x + ( material.clearcoatF90 - material.clearcoatF0 ) * t2Clearcoat.y;
			clearcoatSpecularDirect += lightColor * fresnelClearcoat * LTC_Evaluate( Ncc, viewDir, position, mInvClearcoat, rectCoords );
		#endif
	}
#endif
void RE_Direct_Physical( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	#ifdef USE_CLEARCOAT
		float dotNLcc = saturate( dot( geometryClearcoatNormal, directLight.direction ) );
		vec3 ccIrradiance = dotNLcc * directLight.color;
		clearcoatSpecularDirect += ccIrradiance * BRDF_GGX_Clearcoat( directLight.direction, geometryViewDir, geometryClearcoatNormal, material );
	#endif
	#ifdef USE_SHEEN
 
 		sheenSpecularDirect += irradiance * BRDF_Sheen( directLight.direction, geometryViewDir, geometryNormal, material.sheenColor, material.sheenRoughness );
 
 		float sheenAlbedoV = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
 		float sheenAlbedoL = IBLSheenBRDF( geometryNormal, directLight.direction, material.sheenRoughness );
 
 		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * max( sheenAlbedoV, sheenAlbedoL );
 
 		irradiance *= sheenEnergyComp;
 
 	#endif
	vec3 specularBRDF = BRDF_GGX( directLight.direction, geometryViewDir, geometryNormal, material );
	#ifdef USE_RETROREFLECTION
		vec3 retroViewDir = reflect( - geometryViewDir, geometryNormal );
		vec3 retroSpecularBRDF = BRDF_GGX( directLight.direction, retroViewDir, geometryNormal, material );
		specularBRDF = mix( specularBRDF, retroSpecularBRDF, saturate( material.retroreflectivity ) );
	#endif
	reflectedLight.directSpecular += irradiance * specularBRDF * material.multiScatteringCompensation;
	vec3 halfDir = normalize( directLight.direction + geometryViewDir );
	float dotVH = saturate( dot( geometryViewDir, halfDir ) );
	vec3 F = F_Schlick( material.specularColor, material.specularF90, dotVH );
	#ifdef USE_RETROREFLECTION
		vec3 retroHalfDir = normalize( directLight.direction + retroViewDir );
		float dotRetroVH = saturate( dot( retroViewDir, retroHalfDir ) );
		vec3 retroF = F_Schlick( material.specularColor, material.specularF90, dotRetroVH );
		F = mix( F, retroF, saturate( material.retroreflectivity ) );
	#endif
	#ifdef USE_DIFFUSE_ROUGHNESS
		vec3 diffuseBRDF = BRDF_EON( directLight.direction, geometryViewDir, geometryNormal, material.diffuseColor, material.diffuseRoughness ) * ( 1.0 - material.metalness );
	#else
		vec3 diffuseBRDF = BRDF_Lambert( material.diffuseContribution );
	#endif
	reflectedLight.directDiffuse += irradiance * diffuseBRDF * ( 1.0 - F );
}
void RE_IndirectDiffuse_Physical( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 singleScattering = vec3( 0.0 );
	vec3 multiScattering = vec3( 0.0 );
	#ifdef USE_IRIDESCENCE
		computeMultiscatteringIridescence( material.dfg, material.specularColor, material.specularF90, material.iridescence, material.iridescenceF0Dielectric, singleScattering, multiScattering );
	#else
		computeMultiscattering( material.dfg, material.specularColor, material.specularF90, singleScattering, multiScattering );
	#endif
	#ifdef USE_DIFFUSE_ROUGHNESS
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		vec3 diffuseAlbedo = EON_DirectionalAlbedo( material.diffuseColor, material.diffuseRoughness, dotNV ) * ( 1.0 - material.metalness );
		vec3 diffuse = irradiance * RECIPROCAL_PI * diffuseAlbedo * ( 1.0 - singleScattering - multiScattering );
	#else
		vec3 diffuse = irradiance * BRDF_Lambert( material.diffuseContribution ) * ( 1.0 - singleScattering - multiScattering );
	#endif
	#ifdef USE_SHEEN
		float sheenAlbedo = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
		sheenSpecularIndirect += irradiance * material.sheenColor * sheenAlbedo * RECIPROCAL_PI;
		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * sheenAlbedo;
		diffuse *= sheenEnergyComp;
	#endif
	reflectedLight.indirectDiffuse += diffuse;
}
void RE_IndirectSpecular_Physical( const in vec3 radiance, const in vec3 irradiance, const in vec3 clearcoatRadiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight) {
	#ifdef USE_CLEARCOAT
		clearcoatSpecularIndirect += clearcoatRadiance * EnvironmentBRDF( geometryClearcoatNormal, geometryViewDir, material.clearcoatF0, material.clearcoatF90, material.clearcoatRoughness );
	#endif
	#ifdef USE_SHEEN
		sheenSpecularIndirect += irradiance * material.sheenColor * IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness ) * RECIPROCAL_PI;
 	#endif
	vec3 singleScatteringDielectric = vec3( 0.0 );
	vec3 multiScatteringDielectric = vec3( 0.0 );
	vec3 singleScatteringMetallic = vec3( 0.0 );
	vec3 multiScatteringMetallic = vec3( 0.0 );
	#ifdef USE_IRIDESCENCE
		computeMultiscatteringIridescence( material.dfg, material.specularColor, material.specularF90, material.iridescence, material.iridescenceF0Dielectric, singleScatteringDielectric, multiScatteringDielectric );
		computeMultiscatteringIridescence( material.dfg, material.diffuseColor, material.specularF90, material.iridescence, material.iridescenceF0Metallic, singleScatteringMetallic, multiScatteringMetallic );
	#else
		computeMultiscattering( material.dfg, material.specularColor, material.specularF90, singleScatteringDielectric, multiScatteringDielectric );
		computeMultiscattering( material.dfg, material.diffuseColor, material.specularF90, singleScatteringMetallic, multiScatteringMetallic );
	#endif
	vec3 singleScattering = mix( singleScatteringDielectric, singleScatteringMetallic, material.metalness );
	vec3 multiScattering = mix( multiScatteringDielectric, multiScatteringMetallic, material.metalness );
	vec3 totalScatteringDielectric = singleScatteringDielectric + multiScatteringDielectric;
	#ifdef USE_DIFFUSE_ROUGHNESS
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		vec3 diffuse = EON_DirectionalAlbedo( material.diffuseColor, material.diffuseRoughness, dotNV ) * ( 1.0 - material.metalness ) * ( 1.0 - totalScatteringDielectric );
	#else
		vec3 diffuse = material.diffuseContribution * ( 1.0 - totalScatteringDielectric );
	#endif
	vec3 cosineWeightedIrradiance = irradiance * RECIPROCAL_PI;
	vec3 indirectSpecular = radiance * singleScattering;
	indirectSpecular += multiScattering * cosineWeightedIrradiance;
	vec3 indirectDiffuse = diffuse * cosineWeightedIrradiance;
	#ifdef USE_SHEEN
		float sheenAlbedo = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * sheenAlbedo;
		indirectSpecular *= sheenEnergyComp;
		indirectDiffuse *= sheenEnergyComp;
	#endif
	reflectedLight.indirectSpecular += indirectSpecular;
	reflectedLight.indirectDiffuse += indirectDiffuse;
}
#define RE_Direct				RE_Direct_Physical
#define RE_Direct_RectArea		RE_Direct_RectArea_Physical
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Physical
#define RE_IndirectSpecular		RE_IndirectSpecular_Physical
float computeSpecularOcclusion( const in float dotNV, const in float ambientOcclusion, const in float roughness ) {
	return saturate( pow( dotNV + ambientOcclusion, exp2( - 16.0 * roughness - 1.0 ) ) - 1.0 + ambientOcclusion );
}`,VL=`
vec3 geometryPosition = - vViewPosition;
vec3 geometryNormal = normal;
vec3 geometryViewDir = ( isOrthographic ) ? vec3( 0, 0, 1 ) : normalize( vViewPosition );
vec3 geometryClearcoatNormal = vec3( 0.0 );
#ifdef USE_CLEARCOAT
	geometryClearcoatNormal = clearcoatNormal;
#endif
#ifdef USE_IRIDESCENCE
	float dotNVi = saturate( dot( normal, geometryViewDir ) );
	if ( material.iridescenceThickness == 0.0 ) {
		material.iridescence = 0.0;
	} else {
		material.iridescence = saturate( material.iridescence );
	}
	if ( material.iridescence > 0.0 ) {
		vec3 iridescenceFresnelDielectric = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.specularColor );
		vec3 iridescenceFresnelMetallic = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.diffuseColor );
		material.iridescenceFresnel = mix( iridescenceFresnelDielectric, iridescenceFresnelMetallic, material.metalness );
		material.iridescenceF0Dielectric = Schlick_to_F0( iridescenceFresnelDielectric, 1.0, dotNVi );
		material.iridescenceF0Metallic = Schlick_to_F0( iridescenceFresnelMetallic, 1.0, dotNVi );
	}
#endif
#ifdef STANDARD
	float dotNVms = saturate( dot( geometryNormal, geometryViewDir ) );
	material.dfg = texture2D( dfgLUT, vec2( material.roughness, dotNVms ) ).rg;
	#if ( NUM_SUN_LIGHTS > 0 || NUM_DIR_LIGHTS > 0 || NUM_POINT_LIGHTS > 0 || NUM_SPOT_LIGHTS > 0 )
		float EssMs = material.dfg.x + material.dfg.y;
		material.multiScatteringCompensation = 1.0 + material.specularColorBlended * ( 1.0 / EssMs - 1.0 );
	#endif
#endif
IncidentLight directLight;
#if ( NUM_POINT_LIGHTS > 0 ) && defined( RE_Direct )
	PointLight pointLight;
	#if defined( USE_SHADOWMAP ) && NUM_POINT_LIGHT_SHADOWS > 0
	PointLightShadow pointLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHTS; i ++ ) {
		pointLight = pointLights[ i ];
		getPointLightInfo( pointLight, geometryPosition, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_POINT_LIGHT_SHADOWS ) && ( defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_BASIC ) )
		pointLightShadow = pointLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getPointShadow( pointShadowMap[ i ], pointLightShadow.shadowMapSize, pointLightShadow.shadowIntensity, pointLightShadow.shadowBias, pointLightShadow.shadowRadius, vPointShadowCoord[ i ], pointLightShadow.shadowCameraNear, pointLightShadow.shadowCameraFar ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_SPOT_LIGHTS > 0 ) && defined( RE_Direct )
	SpotLight spotLight;
	vec4 spotColor;
	vec3 spotLightCoord;
	bool inSpotLightMap;
	#if defined( USE_SHADOWMAP ) && NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHTS; i ++ ) {
		spotLight = spotLights[ i ];
		getSpotLightInfo( spotLight, geometryPosition, directLight );
		#if ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#define SPOT_LIGHT_MAP_INDEX UNROLLED_LOOP_INDEX
		#elif ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		#define SPOT_LIGHT_MAP_INDEX NUM_SPOT_LIGHT_MAPS
		#else
		#define SPOT_LIGHT_MAP_INDEX ( UNROLLED_LOOP_INDEX - NUM_SPOT_LIGHT_SHADOWS + NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#endif
		#if ( SPOT_LIGHT_MAP_INDEX < NUM_SPOT_LIGHT_MAPS )
			spotLightCoord = vSpotLightCoord[ i ].xyz / vSpotLightCoord[ i ].w;
			inSpotLightMap = all( lessThan( abs( spotLightCoord * 2. - 1. ), vec3( 1.0 ) ) );
			spotColor = texture2D( spotLightMap[ SPOT_LIGHT_MAP_INDEX ], spotLightCoord.xy );
			directLight.color = inSpotLightMap ? directLight.color * spotColor.rgb : directLight.color;
		#endif
		#undef SPOT_LIGHT_MAP_INDEX
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		spotLightShadow = spotLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( spotShadowMap[ i ], spotLightShadow.shadowMapSize, spotLightShadow.shadowIntensity, spotLightShadow.shadowBias, spotLightShadow.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_SUN_LIGHTS > 0 ) && defined( RE_Direct )
	SunLight sunLight;
	#if defined( USE_SHADOWMAP ) && NUM_SUN_LIGHT_SHADOWS > 0
	SunLightShadow sunLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SUN_LIGHTS; i ++ ) {
		sunLight = sunLights[ i ];
		getSunLightInfo( sunLight, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_SUN_LIGHT_SHADOWS )
		sunLightShadow = sunLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getSunShadow( sunShadowMap[ i ], sunLightShadow, UNROLLED_LOOP_INDEX ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_DIR_LIGHTS > 0 ) && defined( RE_Direct )
	DirectionalLight directionalLight;
	#if defined( USE_SHADOWMAP ) && NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHTS; i ++ ) {
		directionalLight = directionalLights[ i ];
		getDirectionalLightInfo( directionalLight, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_DIR_LIGHT_SHADOWS )
		directionalLightShadow = directionalLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( directionalShadowMap[ i ], directionalLightShadow.shadowMapSize, directionalLightShadow.shadowIntensity, directionalLightShadow.shadowBias, directionalLightShadow.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_RECT_AREA_LIGHTS > 0 ) && defined( RE_Direct_RectArea )
	RectAreaLight rectAreaLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_RECT_AREA_LIGHTS; i ++ ) {
		rectAreaLight = rectAreaLights[ i ];
		RE_Direct_RectArea( rectAreaLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if defined( RE_IndirectDiffuse )
	vec3 iblIrradiance = vec3( 0.0 );
	vec3 irradiance = getAmbientLightIrradiance( ambientLightColor );
	#if defined( USE_LIGHT_PROBES )
		irradiance += getLightProbeIrradiance( lightProbe, geometryNormal );
	#endif
	#if ( NUM_HEMI_LIGHTS > 0 )
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_HEMI_LIGHTS; i ++ ) {
			irradiance += getHemisphereLightIrradiance( hemisphereLights[ i ], geometryNormal );
		}
		#pragma unroll_loop_end
	#endif
	#if NUM_LIGHT_PROBE_GRIDS > 0
		vec3 probeWorldPos = ( ( vec4( geometryPosition, 1.0 ) - viewMatrix[ 3 ] ) * viewMatrix ).xyz;
		vec3 probeWorldNormal = transformNormalByInverseViewMatrix( geometryNormal, viewMatrix );
		int probeGrid = - 1;
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_LIGHT_PROBE_GRIDS; i ++ ) {
			if ( isInsideLightProbeGrid( probeWorldPos, probeWorldNormal, probesMin[ i ], probesMax[ i ], probesResolution[ i ] ) ) probeGrid = UNROLLED_LOOP_INDEX;
		}
		#pragma unroll_loop_end
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_LIGHT_PROBE_GRIDS; i ++ ) {
			if ( probeGrid == UNROLLED_LOOP_INDEX ) irradiance += getLightProbeGridIrradiance( probesSH[ i ], probesMin[ i ], probesMax[ i ], probesResolution[ i ], probeWorldPos, probeWorldNormal );
		}
		#pragma unroll_loop_end
	#endif
#endif
#if defined( RE_IndirectSpecular )
	vec3 radiance = vec3( 0.0 );
	vec3 clearcoatRadiance = vec3( 0.0 );
#endif`,zL=`#if defined( RE_IndirectDiffuse )
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		vec3 lightMapIrradiance = lightMapTexel.rgb * lightMapIntensity;
		irradiance += lightMapIrradiance;
	#endif
	#if defined( USE_ENVMAP ) && defined( ENVMAP_TYPE_PMREM )
		#if defined( STANDARD ) || defined( LAMBERT ) || defined( PHONG )
			iblIrradiance += getIBLIrradiance( geometryNormal );
		#endif
	#endif
#endif
#if defined( USE_ENVMAP ) && defined( RE_IndirectSpecular )
	#ifdef USE_ANISOTROPY
		vec3 iblRadiance = getIBLAnisotropyRadiance( geometryViewDir, geometryNormal, material.roughness, material.anisotropyB, material.anisotropy );
	#else
		vec3 iblRadiance = getIBLRadiance( geometryViewDir, geometryNormal, material.roughness );
	#endif
	#ifdef USE_RETROREFLECTION
		#ifdef USE_ANISOTROPY
			vec3 retroIBLRadiance = getIBLAnisotropyRetroRadiance( geometryViewDir, geometryNormal, material.roughness, material.anisotropyB, material.anisotropy );
		#else
			vec3 retroIBLRadiance = getIBLRetroRadiance( geometryViewDir, geometryNormal, material.roughness );
		#endif
		iblRadiance = mix( iblRadiance, retroIBLRadiance, saturate( material.retroreflectivity ) );
	#endif
	radiance += iblRadiance;
	#ifdef USE_CLEARCOAT
		clearcoatRadiance += getIBLRadiance( geometryViewDir, geometryClearcoatNormal, material.clearcoatRoughness );
	#endif
#endif`,GL=`#if defined( RE_IndirectDiffuse )
	#if defined( LAMBERT ) || defined( PHONG )
		irradiance += iblIrradiance;
	#endif
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,jL=`#if NUM_LIGHT_PROBE_GRIDS > 0
uniform highp sampler3D probesSH[ NUM_LIGHT_PROBE_GRIDS ];
uniform vec3 probesMin[ NUM_LIGHT_PROBE_GRIDS ];
uniform vec3 probesMax[ NUM_LIGHT_PROBE_GRIDS ];
uniform vec3 probesResolution[ NUM_LIGHT_PROBE_GRIDS ];
bool isInsideLightProbeGrid( vec3 worldPos, vec3 worldNormal, vec3 probesMin, vec3 probesMax, vec3 probesResolution ) {
	vec3 spacing = ( probesMax - probesMin ) / probesResolution;
	vec3 samplePos = worldPos + worldNormal * spacing * 0.5;
	vec3 margin = spacing * 0.01;
	return all( greaterThanEqual( samplePos, probesMin - margin ) ) && all( lessThanEqual( samplePos, probesMax + margin ) );
}
vec3 getLightProbeGridIrradiance( highp sampler3D probesSH, vec3 probesMin, vec3 probesMax, vec3 probesResolution, vec3 worldPos, vec3 worldNormal ) {
	vec3 res = probesResolution;
	vec3 gridRange = probesMax - probesMin;
	vec3 probeSpacing = gridRange / res;
	vec3 samplePos = worldPos + worldNormal * probeSpacing * 0.5;
	vec3 uvw = clamp( ( samplePos - probesMin ) / gridRange, 0.5 / res, 1.0 - 0.5 / res );
	float nz          = res.z;
	float paddedSlices = nz + 2.0;
	float atlasDepth  = 7.0 * paddedSlices;
	float uvZBase     = uvw.z * nz + 1.0;
	vec4 s0 = texture( probesSH, vec3( uvw.xy, ( uvZBase                       ) / atlasDepth ) );
	vec4 s1 = texture( probesSH, vec3( uvw.xy, ( uvZBase +       paddedSlices   ) / atlasDepth ) );
	vec4 s2 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 2.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s3 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 3.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s4 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 4.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s5 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 5.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s6 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 6.0 * paddedSlices   ) / atlasDepth ) );
	vec3 c0 = s0.xyz;
	vec3 c1 = vec3( s0.w, s1.xy );
	vec3 c2 = vec3( s1.zw, s2.x );
	vec3 c3 = s2.yzw;
	vec3 c4 = s3.xyz;
	vec3 c5 = vec3( s3.w, s4.xy );
	vec3 c6 = vec3( s4.zw, s5.x );
	vec3 c7 = s5.yzw;
	vec3 c8 = s6.xyz;
	float x = worldNormal.x, y = worldNormal.y, z = worldNormal.z;
	vec3 result = c0 * 0.886227;
	result += c1 * 2.0 * 0.511664 * y;
	result += c2 * 2.0 * 0.511664 * z;
	result += c3 * 2.0 * 0.511664 * x;
	result += c4 * 2.0 * 0.429043 * x * y;
	result += c5 * 2.0 * 0.429043 * y * z;
	result += c6 * ( 0.743125 * z * z - 0.247708 );
	result += c7 * 2.0 * 0.429043 * x * z;
	result += c8 * 0.429043 * ( x * x - y * y );
	return max( result, vec3( 0.0 ) );
}
#endif`,WL=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	gl_FragDepth = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,$L=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,qL=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,XL=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	vFragDepth = 1.0 + gl_Position.w;
	vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
#endif`,YL=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = sRGBTransferEOTF( sampledDiffuseColor );
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,ZL=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,KL=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
	#if defined( USE_POINTS_UV )
		vec2 uv = vUv;
	#else
		vec2 uv = ( uvTransform * vec3( gl_PointCoord.x, 1.0 - gl_PointCoord.y, 1 ) ).xy;
	#endif
#endif
#ifdef USE_MAP
	diffuseColor *= texture2D( map, uv );
#endif
#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, uv ).g;
#endif`,JL=`#if defined( USE_POINTS_UV )
	varying vec2 vUv;
#else
	#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
		uniform mat3 uvTransform;
	#endif
#endif
#ifdef USE_MAP
	uniform sampler2D map;
#endif
#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,QL=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,eF=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,tF=`#ifdef USE_INSTANCING_MORPH
	float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	float morphTargetBaseInfluence = texelFetch( morphTexture, ivec2( 0, gl_InstanceID ), 0 ).r;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		morphTargetInfluences[i] =  texelFetch( morphTexture, ivec2( i + 1, gl_InstanceID ), 0 ).r;
	}
#endif`,nF=`#if defined( USE_MORPHCOLORS )
	#if defined( USE_COLOR_ALPHA )
		vColor *= morphTargetBaseInfluence;
	#elif defined( USE_COLOR )
		vColor.rgb *= morphTargetBaseInfluence;
	#endif
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		#if defined( USE_COLOR_ALPHA )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ) * morphTargetInfluences[ i ];
		#elif defined( USE_COLOR )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor.rgb += getMorph( gl_VertexID, i, 2 ).rgb * morphTargetInfluences[ i ];
		#endif
	}
#endif`,iF=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,rF=`#ifdef USE_MORPHTARGETS
	#ifndef USE_INSTANCING_MORPH
		uniform float morphTargetBaseInfluence;
		uniform float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	#endif
	uniform sampler2DArray morphTargetsTexture;
	uniform ivec2 morphTargetsTextureSize;
	vec4 getMorph( const in int vertexIndex, const in int morphTargetIndex, const in int offset ) {
		int texelIndex = vertexIndex * MORPHTARGETS_TEXTURE_STRIDE + offset;
		int y = texelIndex / morphTargetsTextureSize.x;
		int x = texelIndex - y * morphTargetsTextureSize.x;
		ivec3 morphUV = ivec3( x, y, morphTargetIndex );
		return texelFetch( morphTargetsTexture, morphUV, 0 );
	}
#endif`,sF=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,oF=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
#ifdef FLAT_SHADED
	vec3 fdx = dFdx( vViewPosition );
	vec3 fdy = dFdy( vViewPosition );
	vec3 normal = normalize( cross( fdx, fdy ) );
#else
	vec3 normal = normalize( vNormal );
	#ifdef DOUBLE_SIDED
		normal *= faceDirection;
	#endif
#endif
#if defined( USE_NORMALMAP_TANGENTSPACE ) || defined( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY )
	#ifdef USE_TANGENT
		mat3 tbn = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn = getTangentFrame( - vViewPosition, normal,
		#if defined( USE_NORMALMAP )
			vNormalMapUv
		#elif defined( USE_CLEARCOAT_NORMALMAP )
			vClearcoatNormalMapUv
		#else
			vUv
		#endif
		);
	#endif
	#ifdef DOUBLE_SIDED
		tbn[0] *= faceDirection;
		tbn[1] *= faceDirection;
	#endif
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	#ifdef USE_TANGENT
		mat3 tbn2 = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn2 = getTangentFrame( - vViewPosition, normal, vClearcoatNormalMapUv );
	#endif
	#ifdef DOUBLE_SIDED
		tbn2[0] *= faceDirection;
		tbn2[1] *= faceDirection;
	#endif
#endif
vec3 nonPerturbedNormal = normal;`,aF=`#ifdef USE_NORMALMAP_OBJECTSPACE
	normal = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#ifdef FLIP_SIDED
		normal = - normal;
	#endif
	#ifdef DOUBLE_SIDED
		normal = normal * faceDirection;
	#endif
	normal = normalize( normalMatrix * normal );
#elif defined( USE_NORMALMAP_TANGENTSPACE )
	vec3 mapN = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#if defined( USE_PACKED_NORMALMAP )
		mapN = vec3( mapN.xy, sqrt( saturate( 1.0 - dot( mapN.xy, mapN.xy ) ) ) );
	#endif
	mapN.xy *= normalScale;
	normal = normalize( tbn * mapN );
#elif defined( USE_BUMPMAP )
	normal = perturbNormalArb( - vViewPosition, normal, dHdxy_fwd(), faceDirection );
#endif`,cF=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,lF=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,uF=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
		#ifdef FLIP_SIDED
			vBitangent = - vBitangent;
		#endif
	#endif
#endif`,dF=`#ifdef USE_NORMALMAP
	uniform sampler2D normalMap;
	uniform vec2 normalScale;
#endif
#ifdef USE_NORMALMAP_OBJECTSPACE
	uniform mat3 normalMatrix;
#endif
#if ! defined ( USE_TANGENT ) && ( defined ( USE_NORMALMAP_TANGENTSPACE ) || defined ( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY ) )
	mat3 getTangentFrame( vec3 eye_pos, vec3 surf_norm, vec2 uv ) {
		vec3 q0 = dFdx( eye_pos.xyz );
		vec3 q1 = dFdy( eye_pos.xyz );
		vec2 st0 = dFdx( uv.st );
		vec2 st1 = dFdy( uv.st );
		vec3 N = surf_norm;
		vec3 q1perp = cross( q1, N );
		vec3 q0perp = cross( N, q0 );
		vec3 T = q1perp * st0.x + q0perp * st1.x;
		vec3 B = q1perp * st0.y + q0perp * st1.y;
		float det = max( dot( T, T ), dot( B, B ) );
		float scale = ( det == 0.0 ) ? 0.0 : inversesqrt( det );
		return mat3( T * scale, B * scale, N );
	}
#endif`,fF=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,hF=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,pF=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,mF=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,gF=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,yF=`vec3 packNormalToRGB( const in vec3 normal ) {
	return normalize( normal ) * 0.5 + 0.5;
}
vec3 unpackRGBToNormal( const in vec3 rgb ) {
	return 2.0 * rgb.xyz - 1.0;
}
const float PackUpscale = 256. / 255.;const float UnpackDownscale = 255. / 256.;const float ShiftRight8 = 1. / 256.;
const float Inv255 = 1. / 255.;
const vec4 PackFactors = vec4( 1.0, 256.0, 256.0 * 256.0, 256.0 * 256.0 * 256.0 );
const vec2 UnpackFactors2 = vec2( UnpackDownscale, 1.0 / PackFactors.g );
const vec3 UnpackFactors3 = vec3( UnpackDownscale / PackFactors.rg, 1.0 / PackFactors.b );
const vec4 UnpackFactors4 = vec4( UnpackDownscale / PackFactors.rgb, 1.0 / PackFactors.a );
vec4 packDepthToRGBA( const in float v ) {
	if( v <= 0.0 )
		return vec4( 0., 0., 0., 0. );
	if( v >= 1.0 )
		return vec4( 1., 1., 1., 1. );
	float vuf;
	float af = modf( v * PackFactors.a, vuf );
	float bf = modf( vuf * ShiftRight8, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec4( vuf * Inv255, gf * PackUpscale, bf * PackUpscale, af );
}
vec3 packDepthToRGB( const in float v ) {
	if( v <= 0.0 )
		return vec3( 0., 0., 0. );
	if( v >= 1.0 )
		return vec3( 1., 1., 1. );
	float vuf;
	float bf = modf( v * PackFactors.b, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec3( vuf * Inv255, gf * PackUpscale, bf );
}
vec2 packDepthToRG( const in float v ) {
	if( v <= 0.0 )
		return vec2( 0., 0. );
	if( v >= 1.0 )
		return vec2( 1., 1. );
	float vuf;
	float gf = modf( v * 256., vuf );
	return vec2( vuf * Inv255, gf );
}
float unpackRGBAToDepth( const in vec4 v ) {
	return dot( v, UnpackFactors4 );
}
float unpackRGBToDepth( const in vec3 v ) {
	return dot( v, UnpackFactors3 );
}
float unpackRGToDepth( const in vec2 v ) {
	return v.r * UnpackFactors2.r + v.g * UnpackFactors2.g;
}
vec4 pack2HalfToRGBA( const in vec2 v ) {
	vec4 r = vec4( v.x, fract( v.x * 255.0 ), v.y, fract( v.y * 255.0 ) );
	return vec4( r.x - r.y / 255.0, r.y, r.z - r.w / 255.0, r.w );
}
vec2 unpackRGBATo2Half( const in vec4 v ) {
	return vec2( v.x + ( v.y / 255.0 ), v.z + ( v.w / 255.0 ) );
}
float viewZToOrthographicDepth( const in float viewZ, const in float near, const in float far ) {
	return ( viewZ + near ) / ( near - far );
}
float orthographicDepthToViewZ( const in float depth, const in float near, const in float far ) {
	#ifdef USE_REVERSED_DEPTH_BUFFER
	
		return depth * ( far - near ) - far;
	#else
		return depth * ( near - far ) - near;
	#endif
}
float viewZToPerspectiveDepth( const in float viewZ, const in float near, const in float far ) {
	return ( ( near + viewZ ) * far ) / ( ( far - near ) * viewZ );
}
float perspectiveDepthToViewZ( const in float depth, const in float near, const in float far ) {
	
	#ifdef USE_REVERSED_DEPTH_BUFFER
		return ( near * far ) / ( ( near - far ) * depth - near );
	#else
		return ( near * far ) / ( ( far - near ) * depth - far );
	#endif
}`,vF=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,_F=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,EF=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,xF=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,SF=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,MF=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,bF=`#if NUM_SPOT_LIGHT_COORDS > 0
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#if NUM_SPOT_LIGHT_MAPS > 0
	uniform sampler2D spotLightMap[ NUM_SPOT_LIGHT_MAPS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_SUN_LIGHT_SHADOWS > 0
		#define SUN_LIGHT_CASCADES 2
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow sunShadowMap[ NUM_SUN_LIGHT_SHADOWS ];
		#else
			uniform sampler2D sunShadowMap[ NUM_SUN_LIGHT_SHADOWS ];
		#endif
		uniform mat4 sunShadowMatrix[ NUM_SUN_LIGHT_SHADOWS * SUN_LIGHT_CASCADES ];
		uniform vec4 sunShadowCascade[ NUM_SUN_LIGHT_SHADOWS * SUN_LIGHT_CASCADES ];
		varying vec4 vSunShadowWorldPosition;
		varying vec3 vSunShadowWorldNormal;
		struct SunLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SunLightShadow sunLightShadows[ NUM_SUN_LIGHT_SHADOWS ];
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		#else
			uniform sampler2D directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		#endif
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		#else
			uniform sampler2D spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		#endif
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform samplerCubeShadow pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		#elif defined( SHADOWMAP_TYPE_BASIC )
			uniform samplerCube pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		#endif
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
	#if defined( SHADOWMAP_TYPE_PCF )
		float interleavedGradientNoise( vec2 position ) {
			return fract( 52.9829189 * fract( dot( position, vec2( 0.06711056, 0.00583715 ) ) ) );
		}
		vec2 vogelDiskSample( int sampleIndex, int samplesCount, float phi ) {
			const float goldenAngle = 2.399963229728653;
			float r = sqrt( ( float( sampleIndex ) + 0.5 ) / float( samplesCount ) );
			float theta = float( sampleIndex ) * goldenAngle + phi;
			return vec2( cos( theta ), sin( theta ) ) * r;
		}
	#endif
	#if defined( SHADOWMAP_TYPE_PCF )
		float getShadow( sampler2DShadow shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				vec2 texelSize = vec2( 1.0 ) / shadowMapSize;
				vec2 radius = shadowRadius * texelSize;
				float phi = interleavedGradientNoise( gl_FragCoord.xy ) * PI2;
				shadow = (
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 0, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 1, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 2, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 3, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 4, 5, phi ) * radius, shadowCoord.z ) )
				) * 0.2;
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#elif defined( SHADOWMAP_TYPE_VSM )
		float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				vec2 distribution = texture2D( shadowMap, shadowCoord.xy ).rg;
				float mean = distribution.x;
				float variance = distribution.y * distribution.y;
				#ifdef USE_REVERSED_DEPTH_BUFFER
					float hard_shadow = step( mean, shadowCoord.z );
				#else
					float hard_shadow = step( shadowCoord.z, mean );
				#endif
				
				if ( hard_shadow == 1.0 ) {
					shadow = 1.0;
				} else {
					variance = max( variance, 0.0000001 );
					float d = shadowCoord.z - mean;
					float p_max = variance / ( variance + d * d );
					p_max = clamp( ( p_max - 0.3 ) / 0.65, 0.0, 1.0 );
					shadow = max( hard_shadow, p_max );
				}
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#else
		float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				float depth = texture2D( shadowMap, shadowCoord.xy ).r;
				#ifdef USE_REVERSED_DEPTH_BUFFER
					shadow = step( depth, shadowCoord.z );
				#else
					shadow = step( shadowCoord.z, depth );
				#endif
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#endif
	#if NUM_SUN_LIGHT_SHADOWS > 0
		float getSunShadow(
			#if defined( SHADOWMAP_TYPE_PCF )
				sampler2DShadow shadowMap,
			#else
				sampler2D shadowMap,
			#endif
			SunLightShadow sunLightShadow,
			int shadowIndex
		) {
			vec4 shadowWorldPosition = vec4( vSunShadowWorldPosition.xyz + vSunShadowWorldNormal * sunLightShadow.shadowNormalBias, 1.0 );
			float viewDepth = vSunShadowWorldPosition.w;
			int cascadeOffset = shadowIndex * SUN_LIGHT_CASCADES;
			float shadow = 1.0;
			for ( int i = SUN_LIGHT_CASCADES - 1; i >= 0; i -- ) {
				vec4 cascade = sunShadowCascade[ cascadeOffset + i ];
				if ( viewDepth >= cascade.x && viewDepth < cascade.y ) {
					float cascadeShadow = getShadow(
						shadowMap,
						sunLightShadow.shadowMapSize,
						sunLightShadow.shadowIntensity,
						sunLightShadow.shadowBias,
						sunLightShadow.shadowRadius,
						sunShadowMatrix[ cascadeOffset + i ] * shadowWorldPosition
					);
					shadow = mix( cascadeShadow, shadow, smoothstep( cascade.z, cascade.y, viewDepth ) );
				}
			}
			return shadow;
		}
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
	#if defined( SHADOWMAP_TYPE_PCF )
	float getPointShadow( samplerCubeShadow shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		float shadow = 1.0;
		vec3 lightToPosition = shadowCoord.xyz;
		vec3 bd3D = normalize( lightToPosition );
		vec3 absVec = abs( lightToPosition );
		float viewSpaceZ = max( max( absVec.x, absVec.y ), absVec.z );
		if ( viewSpaceZ - shadowCameraFar <= 0.0 && viewSpaceZ - shadowCameraNear >= 0.0 ) {
			float lightDistance = length( lightToPosition );
			float depthRange = shadowCameraFar - shadowCameraNear;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				float depthA = - shadowCameraNear / depthRange - shadowBias;
				float depthB = shadowCameraNear * shadowCameraFar / ( depthRange * lightDistance );
			#else
				float depthA = shadowCameraFar / depthRange + shadowBias;
				float depthB = - shadowCameraNear * shadowCameraFar / ( depthRange * lightDistance );
			#endif
			float texelSize = shadowRadius / shadowMapSize.x;
			vec3 absDir = abs( bd3D );
			vec3 tangent = absDir.x > absDir.z ? vec3( 0.0, 1.0, 0.0 ) : vec3( 1.0, 0.0, 0.0 );
			tangent = normalize( cross( bd3D, tangent ) );
			vec3 bitangent = cross( bd3D, tangent );
			float phi = interleavedGradientNoise( gl_FragCoord.xy ) * PI2;
			shadow = 0.0;
			for ( int i = 0; i < 5; i ++ ) {
				vec2 offset = vogelDiskSample( i, 5, phi );
				vec3 direction = bd3D + ( tangent * offset.x + bitangent * offset.y ) * texelSize;
				vec3 absDirection = abs( direction );
				float dp = depthA + depthB / max( max( absDirection.x, absDirection.y ), absDirection.z );
				shadow += texture( shadowMap, vec4( direction, dp ) );
			}
			shadow *= 0.2;
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
	#elif defined( SHADOWMAP_TYPE_BASIC )
	float getPointShadow( samplerCube shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		float shadow = 1.0;
		vec3 lightToPosition = shadowCoord.xyz;
		vec3 absVec = abs( lightToPosition );
		float viewSpaceZ = max( max( absVec.x, absVec.y ), absVec.z );
		if ( viewSpaceZ - shadowCameraFar <= 0.0 && viewSpaceZ - shadowCameraNear >= 0.0 ) {
			float dp = ( shadowCameraFar * ( viewSpaceZ - shadowCameraNear ) ) / ( viewSpaceZ * ( shadowCameraFar - shadowCameraNear ) );
			dp += shadowBias;
			vec3 bd3D = normalize( lightToPosition );
			float depth = textureCube( shadowMap, bd3D ).r;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				depth = 1.0 - depth;
			#endif
			shadow = step( dp, depth );
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
	#endif
	#endif
#endif`,wF=`#if NUM_SPOT_LIGHT_COORDS > 0
	uniform mat4 spotLightMatrix[ NUM_SPOT_LIGHT_COORDS ];
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_SUN_LIGHT_SHADOWS > 0
		varying vec4 vSunShadowWorldPosition;
		varying vec3 vSunShadowWorldNormal;
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
		uniform mat4 directionalShadowMatrix[ NUM_DIR_LIGHT_SHADOWS ];
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		uniform mat4 pointShadowMatrix[ NUM_POINT_LIGHT_SHADOWS ];
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
#endif`,TF=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_SUN_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
	#ifdef HAS_NORMAL
		vec3 shadowWorldNormal = transformNormalByInverseViewMatrix( transformedNormal, viewMatrix );
	#else
		vec3 shadowWorldNormal = vec3( 0.0 );
	#endif
	vec4 shadowWorldPosition;
#endif
#if defined( USE_SHADOWMAP )
	#if NUM_SUN_LIGHT_SHADOWS > 0
		vSunShadowWorldPosition = vec4( worldPosition.xyz, - mvPosition.z );
		vSunShadowWorldNormal = shadowWorldNormal;
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * directionalLightShadows[ i ].shadowNormalBias, 0 );
			vDirectionalShadowCoord[ i ] = directionalShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * pointLightShadows[ i ].shadowNormalBias, 0 );
			vPointShadowCoord[ i ] = pointShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
#endif
#if NUM_SPOT_LIGHT_COORDS > 0
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_COORDS; i ++ ) {
		shadowWorldPosition = worldPosition;
		#if ( defined( USE_SHADOWMAP ) && UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
			shadowWorldPosition.xyz += shadowWorldNormal * spotLightShadows[ i ].shadowNormalBias;
		#endif
		vSpotLightCoord[ i ] = spotLightMatrix[ i ] * shadowWorldPosition;
	}
	#pragma unroll_loop_end
#endif`,CF=`float getShadowMask() {
	float shadow = 1.0;
	#ifdef USE_SHADOWMAP
	#if NUM_SUN_LIGHT_SHADOWS > 0
	SunLightShadow sunLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SUN_LIGHT_SHADOWS; i ++ ) {
		sunLight = sunLightShadows[ i ];
		shadow *= receiveShadow ? getSunShadow( sunShadowMap[ i ], sunLight, UNROLLED_LOOP_INDEX ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
		directionalLight = directionalLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( directionalShadowMap[ i ], directionalLight.shadowMapSize, directionalLight.shadowIntensity, directionalLight.shadowBias, directionalLight.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_SHADOWS; i ++ ) {
		spotLight = spotLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( spotShadowMap[ i ], spotLight.shadowMapSize, spotLight.shadowIntensity, spotLight.shadowBias, spotLight.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0 && ( defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_BASIC ) )
	PointLightShadow pointLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
		pointLight = pointLightShadows[ i ];
		shadow *= receiveShadow ? getPointShadow( pointShadowMap[ i ], pointLight.shadowMapSize, pointLight.shadowIntensity, pointLight.shadowBias, pointLight.shadowRadius, vPointShadowCoord[ i ], pointLight.shadowCameraNear, pointLight.shadowCameraFar ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#endif
	return shadow;
}`,DF=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,IF=`#ifdef USE_SKINNING
	uniform mat4 bindMatrix;
	uniform mat4 bindMatrixInverse;
	uniform highp sampler2D boneTexture;
	mat4 getBoneMatrix( const in float i ) {
		int size = textureSize( boneTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( boneTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( boneTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( boneTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( boneTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
#endif`,AF=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,RF=`#ifdef USE_SKINNING
	mat4 skinMatrix = mat4( 0.0 );
	skinMatrix += skinWeight.x * boneMatX;
	skinMatrix += skinWeight.y * boneMatY;
	skinMatrix += skinWeight.z * boneMatZ;
	skinMatrix += skinWeight.w * boneMatW;
	skinMatrix = bindMatrixInverse * skinMatrix * bindMatrix;
	objectNormal = vec4( skinMatrix * vec4( objectNormal, 0.0 ) ).xyz;
	#ifdef USE_TANGENT
		objectTangent = vec4( skinMatrix * vec4( objectTangent, 0.0 ) ).xyz;
	#endif
#endif`,NF=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,PF=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,OF=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,LF=`#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
uniform float toneMappingExposure;
vec3 LinearToneMapping( vec3 color ) {
	return saturate( toneMappingExposure * color );
}
vec3 ReinhardToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	return saturate( color / ( vec3( 1.0 ) + color ) );
}
vec3 CineonToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	color = max( vec3( 0.0 ), color - 0.004 );
	return pow( ( color * ( 6.2 * color + 0.5 ) ) / ( color * ( 6.2 * color + 1.7 ) + 0.06 ), vec3( 2.2 ) );
}
vec3 RRTAndODTFit( vec3 v ) {
	vec3 a = v * ( v + 0.0245786 ) - 0.000090537;
	vec3 b = v * ( 0.983729 * v + 0.4329510 ) + 0.238081;
	return a / b;
}
vec3 ACESFilmicToneMapping( vec3 color ) {
	const mat3 ACESInputMat = mat3(
		vec3( 0.59719, 0.07600, 0.02840 ),		vec3( 0.35458, 0.90834, 0.13383 ),
		vec3( 0.04823, 0.01566, 0.83777 )
	);
	const mat3 ACESOutputMat = mat3(
		vec3(  1.60475, -0.10208, -0.00327 ),		vec3( -0.53108,  1.10813, -0.07276 ),
		vec3( -0.07367, -0.00605,  1.07602 )
	);
	color *= toneMappingExposure / 0.6;
	color = ACESInputMat * color;
	color = RRTAndODTFit( color );
	color = ACESOutputMat * color;
	return saturate( color );
}
const mat3 LINEAR_REC2020_TO_LINEAR_SRGB = mat3(
	vec3( 1.6605, - 0.1246, - 0.0182 ),
	vec3( - 0.5876, 1.1329, - 0.1006 ),
	vec3( - 0.0728, - 0.0083, 1.1187 )
);
const mat3 LINEAR_SRGB_TO_LINEAR_REC2020 = mat3(
	vec3( 0.6274, 0.0691, 0.0164 ),
	vec3( 0.3293, 0.9195, 0.0880 ),
	vec3( 0.0433, 0.0113, 0.8956 )
);
vec3 agxDefaultContrastApprox( vec3 x ) {
	vec3 x2 = x * x;
	vec3 x4 = x2 * x2;
	return + 15.5 * x4 * x2
		- 40.14 * x4 * x
		+ 31.96 * x4
		- 6.868 * x2 * x
		+ 0.4298 * x2
		+ 0.1191 * x
		- 0.00232;
}
vec3 AgXToneMapping( vec3 color ) {
	const mat3 AgXInsetMatrix = mat3(
		vec3( 0.856627153315983, 0.137318972929847, 0.11189821299995 ),
		vec3( 0.0951212405381588, 0.761241990602591, 0.0767994186031903 ),
		vec3( 0.0482516061458583, 0.101439036467562, 0.811302368396859 )
	);
	const mat3 AgXOutsetMatrix = mat3(
		vec3( 1.1271005818144368, - 0.1413297634984383, - 0.14132976349843826 ),
		vec3( - 0.11060664309660323, 1.157823702216272, - 0.11060664309660294 ),
		vec3( - 0.016493938717834573, - 0.016493938717834257, 1.2519364065950405 )
	);
	const float AgxMinEv = - 12.47393;	const float AgxMaxEv = 4.026069;
	color *= toneMappingExposure;
	color = LINEAR_SRGB_TO_LINEAR_REC2020 * color;
	color = AgXInsetMatrix * color;
	color = max( color, 1e-10 );	color = log2( color );
	color = ( color - AgxMinEv ) / ( AgxMaxEv - AgxMinEv );
	color = clamp( color, 0.0, 1.0 );
	color = agxDefaultContrastApprox( color );
	color = AgXOutsetMatrix * color;
	color = pow( max( vec3( 0.0 ), color ), vec3( 2.2 ) );
	color = LINEAR_REC2020_TO_LINEAR_SRGB * color;
	color = clamp( color, 0.0, 1.0 );
	return color;
}
vec3 NeutralToneMapping( vec3 color ) {
	const float StartCompression = 0.8 - 0.04;
	const float Desaturation = 0.15;
	color *= toneMappingExposure;
	float x = min( color.r, min( color.g, color.b ) );
	float offset = x < 0.08 ? x - 6.25 * x * x : 0.04;
	color -= offset;
	float peak = max( color.r, max( color.g, color.b ) );
	if ( peak < StartCompression ) return color;
	float d = 1. - StartCompression;
	float newPeak = 1. - d * d / ( peak + d - StartCompression );
	color *= newPeak / peak;
	float g = 1. - 1. / ( Desaturation * ( peak - newPeak ) + 1. );
	return mix( color, vec3( newPeak ), g );
}
vec3 CustomToneMapping( vec3 color ) { return color; }`,FF=`#ifdef USE_TRANSMISSION
	material.transmission = transmission;
	material.transmissionAlpha = 1.0;
	material.thickness = thickness;
	material.attenuationDistance = attenuationDistance;
	material.attenuationColor = attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		material.transmission *= texture2D( transmissionMap, vTransmissionMapUv ).r;
	#endif
	#ifdef USE_THICKNESSMAP
		material.thickness *= texture2D( thicknessMap, vThicknessMapUv ).g;
	#endif
	vec3 pos = vWorldPosition;
	vec3 v = normalize( cameraPosition - pos );
	vec3 n = transformNormalByInverseViewMatrix( normal, viewMatrix );
	vec4 transmitted = getIBLVolumeRefraction(
		n, v, material.roughness, material.diffuseContribution, material.specularColorBlended, material.specularF90,
		pos, modelMatrix, viewMatrix, projectionMatrix, material.dispersion, material.ior, material.thickness,
		material.attenuationColor, material.attenuationDistance );
	material.transmissionAlpha = mix( material.transmissionAlpha, transmitted.a, material.transmission );
	totalDiffuse = mix( totalDiffuse, transmitted.rgb, material.transmission );
#endif`,kF=`#ifdef USE_TRANSMISSION
	uniform float transmission;
	uniform float thickness;
	uniform float attenuationDistance;
	uniform vec3 attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		uniform sampler2D transmissionMap;
	#endif
	#ifdef USE_THICKNESSMAP
		uniform sampler2D thicknessMap;
	#endif
	uniform vec2 transmissionSamplerSize;
	uniform sampler2D transmissionSamplerMap;
	uniform mat4 modelMatrix;
	uniform mat4 projectionMatrix;
	varying vec3 vWorldPosition;
	float w0( float a ) {
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - a + 3.0 ) - 3.0 ) + 1.0 );
	}
	float w1( float a ) {
		return ( 1.0 / 6.0 ) * ( a *  a * ( 3.0 * a - 6.0 ) + 4.0 );
	}
	float w2( float a ){
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - 3.0 * a + 3.0 ) + 3.0 ) + 1.0 );
	}
	float w3( float a ) {
		return ( 1.0 / 6.0 ) * ( a * a * a );
	}
	float g0( float a ) {
		return w0( a ) + w1( a );
	}
	float g1( float a ) {
		return w2( a ) + w3( a );
	}
	float h0( float a ) {
		return - 1.0 + w1( a ) / ( w0( a ) + w1( a ) );
	}
	float h1( float a ) {
		return 1.0 + w3( a ) / ( w2( a ) + w3( a ) );
	}
	vec4 bicubic( sampler2D tex, vec2 uv, vec4 texelSize, float lod ) {
		uv = uv * texelSize.zw + 0.5;
		vec2 iuv = floor( uv );
		vec2 fuv = fract( uv );
		float g0x = g0( fuv.x );
		float g1x = g1( fuv.x );
		float h0x = h0( fuv.x );
		float h1x = h1( fuv.x );
		float h0y = h0( fuv.y );
		float h1y = h1( fuv.y );
		vec2 p0 = ( vec2( iuv.x + h0x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p1 = ( vec2( iuv.x + h1x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p2 = ( vec2( iuv.x + h0x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		vec2 p3 = ( vec2( iuv.x + h1x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		return g0( fuv.y ) * ( g0x * textureLod( tex, p0, lod ) + g1x * textureLod( tex, p1, lod ) ) +
			g1( fuv.y ) * ( g0x * textureLod( tex, p2, lod ) + g1x * textureLod( tex, p3, lod ) );
	}
	vec4 textureBicubic( sampler2D sampler, vec2 uv, float lod ) {
		vec2 fLodSize = vec2( textureSize( sampler, int( lod ) ) );
		vec2 cLodSize = vec2( textureSize( sampler, int( lod + 1.0 ) ) );
		vec2 fLodSizeInv = 1.0 / fLodSize;
		vec2 cLodSizeInv = 1.0 / cLodSize;
		vec4 fSample = bicubic( sampler, uv, vec4( fLodSizeInv, fLodSize ), floor( lod ) );
		vec4 cSample = bicubic( sampler, uv, vec4( cLodSizeInv, cLodSize ), ceil( lod ) );
		return mix( fSample, cSample, fract( lod ) );
	}
	vec3 getVolumeTransmissionRay( const in vec3 n, const in vec3 v, const in float thickness, const in float ior, const in mat4 modelMatrix ) {
		vec3 refractionVector = refract( - v, normalize( n ), 1.0 / ior );
		vec3 modelScale;
		modelScale.x = length( vec3( modelMatrix[ 0 ].xyz ) );
		modelScale.y = length( vec3( modelMatrix[ 1 ].xyz ) );
		modelScale.z = length( vec3( modelMatrix[ 2 ].xyz ) );
		return normalize( refractionVector ) * thickness * modelScale;
	}
	float applyIorToRoughness( const in float roughness, const in float ior ) {
		return roughness * clamp( ior * 2.0 - 2.0, 0.0, 1.0 );
	}
	vec4 getTransmissionSample( const in vec2 fragCoord, const in float roughness, const in float ior ) {
		float lod = log2( transmissionSamplerSize.x ) * applyIorToRoughness( roughness, ior );
		return textureBicubic( transmissionSamplerMap, fragCoord.xy, lod );
	}
	vec3 volumeAttenuation( const in float transmissionDistance, const in vec3 attenuationColor, const in float attenuationDistance ) {
		if ( isinf( attenuationDistance ) ) {
			return vec3( 1.0 );
		} else {
			vec3 attenuationCoefficient = -log( attenuationColor ) / attenuationDistance;
			vec3 transmittance = exp( - attenuationCoefficient * transmissionDistance );			return transmittance;
		}
	}
	vec4 getIBLVolumeRefraction( const in vec3 n, const in vec3 v, const in float roughness, const in vec3 diffuseColor,
		const in vec3 specularColor, const in float specularF90, const in vec3 position, const in mat4 modelMatrix,
		const in mat4 viewMatrix, const in mat4 projMatrix, const in float dispersion, const in float ior, const in float thickness,
		const in vec3 attenuationColor, const in float attenuationDistance ) {
		vec4 transmittedLight;
		vec3 transmittance;
		#ifdef USE_DISPERSION
			float halfSpread = ( ior - 1.0 ) * 0.025 * dispersion;
			vec3 iors = vec3( ior - halfSpread, ior, ior + halfSpread );
			for ( int i = 0; i < 3; i ++ ) {
				vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, iors[ i ], modelMatrix );
				vec3 refractedRayExit = position + transmissionRay;
				vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
				vec2 refractionCoords = ndcPos.xy / ndcPos.w;
				refractionCoords += 1.0;
				refractionCoords /= 2.0;
				vec4 transmissionSample = getTransmissionSample( refractionCoords, roughness, iors[ i ] );
				transmittedLight[ i ] = transmissionSample[ i ];
				transmittedLight.a += transmissionSample.a;
				transmittance[ i ] = diffuseColor[ i ] * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance )[ i ];
			}
			transmittedLight.a /= 3.0;
		#else
			vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, ior, modelMatrix );
			vec3 refractedRayExit = position + transmissionRay;
			vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
			vec2 refractionCoords = ndcPos.xy / ndcPos.w;
			refractionCoords += 1.0;
			refractionCoords /= 2.0;
			transmittedLight = getTransmissionSample( refractionCoords, roughness, ior );
			transmittance = diffuseColor * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance );
		#endif
		vec3 attenuatedColor = transmittance * transmittedLight.rgb;
		vec3 F = EnvironmentBRDF( n, v, specularColor, specularF90, roughness );
		float transmittanceFactor = ( transmittance.r + transmittance.g + transmittance.b ) / 3.0;
		return vec4( ( 1.0 - F ) * attenuatedColor, 1.0 - ( 1.0 - transmittedLight.a ) * transmittanceFactor );
	}
#endif`,UF=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_DIFFUSE_ROUGHNESSMAP
	varying vec2 vDiffuseRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_SPECULARMAP
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,BF=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	uniform mat3 mapTransform;
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	uniform mat3 alphaMapTransform;
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	uniform mat3 lightMapTransform;
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	uniform mat3 aoMapTransform;
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	uniform mat3 bumpMapTransform;
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	uniform mat3 normalMapTransform;
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_DISPLACEMENTMAP
	uniform mat3 displacementMapTransform;
	varying vec2 vDisplacementMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	uniform mat3 emissiveMapTransform;
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	uniform mat3 metalnessMapTransform;
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	uniform mat3 roughnessMapTransform;
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_DIFFUSE_ROUGHNESSMAP
	uniform mat3 diffuseRoughnessMapTransform;
	varying vec2 vDiffuseRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	uniform mat3 anisotropyMapTransform;
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	uniform mat3 clearcoatMapTransform;
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform mat3 clearcoatNormalMapTransform;
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform mat3 clearcoatRoughnessMapTransform;
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	uniform mat3 sheenColorMapTransform;
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	uniform mat3 sheenRoughnessMapTransform;
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	uniform mat3 iridescenceMapTransform;
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform mat3 iridescenceThicknessMapTransform;
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SPECULARMAP
	uniform mat3 specularMapTransform;
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	uniform mat3 specularColorMapTransform;
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	uniform mat3 specularIntensityMapTransform;
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,HF=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	vUv = vec3( uv, 1 ).xy;
#endif
#ifdef USE_MAP
	vMapUv = ( mapTransform * vec3( MAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ALPHAMAP
	vAlphaMapUv = ( alphaMapTransform * vec3( ALPHAMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_LIGHTMAP
	vLightMapUv = ( lightMapTransform * vec3( LIGHTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_AOMAP
	vAoMapUv = ( aoMapTransform * vec3( AOMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_BUMPMAP
	vBumpMapUv = ( bumpMapTransform * vec3( BUMPMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_NORMALMAP
	vNormalMapUv = ( normalMapTransform * vec3( NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_DISPLACEMENTMAP
	vDisplacementMapUv = ( displacementMapTransform * vec3( DISPLACEMENTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_EMISSIVEMAP
	vEmissiveMapUv = ( emissiveMapTransform * vec3( EMISSIVEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_METALNESSMAP
	vMetalnessMapUv = ( metalnessMapTransform * vec3( METALNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ROUGHNESSMAP
	vRoughnessMapUv = ( roughnessMapTransform * vec3( ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_DIFFUSE_ROUGHNESSMAP
	vDiffuseRoughnessMapUv = ( diffuseRoughnessMapTransform * vec3( DIFFUSE_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ANISOTROPYMAP
	vAnisotropyMapUv = ( anisotropyMapTransform * vec3( ANISOTROPYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOATMAP
	vClearcoatMapUv = ( clearcoatMapTransform * vec3( CLEARCOATMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	vClearcoatNormalMapUv = ( clearcoatNormalMapTransform * vec3( CLEARCOAT_NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	vClearcoatRoughnessMapUv = ( clearcoatRoughnessMapTransform * vec3( CLEARCOAT_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCEMAP
	vIridescenceMapUv = ( iridescenceMapTransform * vec3( IRIDESCENCEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	vIridescenceThicknessMapUv = ( iridescenceThicknessMapTransform * vec3( IRIDESCENCE_THICKNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_COLORMAP
	vSheenColorMapUv = ( sheenColorMapTransform * vec3( SHEEN_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	vSheenRoughnessMapUv = ( sheenRoughnessMapTransform * vec3( SHEEN_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULARMAP
	vSpecularMapUv = ( specularMapTransform * vec3( SPECULARMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_COLORMAP
	vSpecularColorMapUv = ( specularColorMapTransform * vec3( SPECULAR_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	vSpecularIntensityMapUv = ( specularIntensityMapTransform * vec3( SPECULAR_INTENSITYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_TRANSMISSIONMAP
	vTransmissionMapUv = ( transmissionMapTransform * vec3( TRANSMISSIONMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_THICKNESSMAP
	vThicknessMapUv = ( thicknessMapTransform * vec3( THICKNESSMAP_UV, 1 ) ).xy;
#endif`,VF=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,zF=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,GF=`uniform sampler2D t2D;
uniform float backgroundIntensity;
varying vec2 vUv;
void main() {
	vec4 texColor = texture2D( t2D, vUv );
	#ifdef DECODE_VIDEO_TEXTURE
		texColor = vec4( mix( pow( texColor.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), texColor.rgb * 0.0773993808, vec3( lessThanEqual( texColor.rgb, vec3( 0.04045 ) ) ) ), texColor.w );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,jF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,WF=`uniform float backgroundBlurriness;
uniform float backgroundIntensity;
uniform mat3 backgroundRotation;
varying vec3 vWorldDirection;
#include <envmap_common_pars_fragment>
void main() {
	#ifdef ENVMAP_TYPE_PMREM
		vec4 texColor = textureLod( envMap, backgroundRotation * vWorldDirection, roughnessToMip( backgroundBlurriness ) );
	#else
		vec4 texColor = textureCube( envMap, backgroundRotation * vWorldDirection );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,$F=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,qF=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,XF=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
varying vec2 vHighPrecisionZW;
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vHighPrecisionZW = gl_Position.zw;
}`,YF=`#if DEPTH_PACKING == 3200
	uniform float opacity;
#endif
#include <common>
#include <packing>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
varying vec2 vHighPrecisionZW;
void main() {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#if DEPTH_PACKING == 3200
		diffuseColor.a = opacity;
	#endif
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <logdepthbuf_fragment>
	#ifdef USE_REVERSED_DEPTH_BUFFER
		float fragCoordZ = vHighPrecisionZW[ 0 ] / vHighPrecisionZW[ 1 ];
	#else
		float fragCoordZ = 0.5 * vHighPrecisionZW[ 0 ] / vHighPrecisionZW[ 1 ] + 0.5;
	#endif
	#if DEPTH_PACKING == 3200
		gl_FragColor = vec4( vec3( 1.0 - fragCoordZ ), opacity );
	#elif DEPTH_PACKING == 3201
		gl_FragColor = packDepthToRGBA( fragCoordZ );
	#elif DEPTH_PACKING == 3202
		gl_FragColor = vec4( packDepthToRGB( fragCoordZ ), 1.0 );
	#elif DEPTH_PACKING == 3203
		gl_FragColor = vec4( packDepthToRG( fragCoordZ ), 0.0, 1.0 );
	#endif
}`,ZF=`#define DISTANCE
varying vec3 vWorldPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <worldpos_vertex>
	#include <clipping_planes_vertex>
	vWorldPosition = worldPosition.xyz;
}`,KF=`#define DISTANCE
uniform vec3 referencePosition;
uniform float nearDistance;
uniform float farDistance;
varying vec3 vWorldPosition;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	float dist = length( vWorldPosition - referencePosition );
	dist = ( dist - nearDistance ) / ( farDistance - nearDistance );
	dist = saturate( dist );
	gl_FragColor = vec4( dist, 0.0, 0.0, 1.0 );
}`,JF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,QF=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,e2=`uniform float scale;
attribute float lineDistance;
varying float vLineDistance;
#include <common>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	vLineDistance = scale * lineDistance;
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,t2=`uniform vec3 diffuse;
uniform float opacity;
uniform float dashSize;
uniform float totalSize;
varying float vLineDistance;
#include <common>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	if ( mod( vLineDistance, totalSize ) > dashSize ) {
		discard;
	}
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,n2=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#if defined ( USE_ENVMAP ) || defined ( USE_SKINNING )
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinbase_vertex>
		#include <skinnormal_vertex>
		#include <defaultnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <fog_vertex>
}`,i2=`uniform vec3 diffuse;
uniform float opacity;
#ifndef FLAT_SHADED
	varying vec3 vNormal;
#endif
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		reflectedLight.indirectDiffuse += lightMapTexel.rgb * lightMapIntensity * RECIPROCAL_PI;
	#else
		reflectedLight.indirectDiffuse += vec3( 1.0 );
	#endif
	#include <aomap_fragment>
	reflectedLight.indirectDiffuse *= diffuseColor.rgb;
	vec3 outgoingLight = reflectedLight.indirectDiffuse;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,r2=`#define LAMBERT
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,s2=`#define LAMBERT
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_lambert_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_lambert_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,o2=`#define MATCAP
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <displacementmap_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
	vViewPosition = - mvPosition.xyz;
}`,a2=`#define MATCAP
uniform vec3 diffuse;
uniform float opacity;
uniform sampler2D matcap;
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	vec3 viewDir = normalize( vViewPosition );
	vec3 x = normalize( vec3( viewDir.z, 0.0, - viewDir.x ) );
	vec3 y = cross( viewDir, x );
	vec2 uv = vec2( dot( x, normal ), dot( y, normal ) ) * 0.495 + 0.5;
	#ifdef USE_MATCAP
		vec4 matcapColor = texture2D( matcap, uv );
	#else
		vec4 matcapColor = vec4( vec3( mix( 0.2, 0.8, uv.y ) ), 1.0 );
	#endif
	vec3 outgoingLight = diffuseColor.rgb * matcapColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,c2=`#define NORMAL
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	vViewPosition = - mvPosition.xyz;
#endif
}`,l2=`#define NORMAL
uniform float opacity;
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <uv_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( 0.0, 0.0, 0.0, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	gl_FragColor = vec4( normalize( normal ) * 0.5 + 0.5, diffuseColor.a );
	#ifdef OPAQUE
		gl_FragColor.a = 1.0;
	#endif
}`,u2=`#define PHONG
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,d2=`#define PHONG
uniform vec3 diffuse;
uniform vec3 emissive;
uniform vec3 specular;
uniform float shininess;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_phong_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_phong_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + reflectedLight.directSpecular + reflectedLight.indirectSpecular + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,f2=`#define STANDARD
varying vec3 vViewPosition;
#ifdef USE_TRANSMISSION
	varying vec3 vWorldPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
#ifdef USE_TRANSMISSION
	vWorldPosition = worldPosition.xyz;
#endif
}`,h2=`#define STANDARD
#ifdef PHYSICAL
	#define IOR
	#define USE_SPECULAR
#endif
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float roughness;
uniform float metalness;
uniform float opacity;
#ifdef IOR
	uniform float ior;
#endif
#ifdef USE_SPECULAR
	uniform float specularIntensity;
	uniform vec3 specularColor;
	#ifdef USE_SPECULAR_COLORMAP
		uniform sampler2D specularColorMap;
	#endif
	#ifdef USE_SPECULAR_INTENSITYMAP
		uniform sampler2D specularIntensityMap;
	#endif
#endif
#ifdef USE_CLEARCOAT
	uniform float clearcoat;
	uniform float clearcoatRoughness;
#endif
#ifdef USE_DIFFUSE_ROUGHNESS
	uniform float diffuseRoughness;
	#ifdef USE_DIFFUSE_ROUGHNESSMAP
		uniform sampler2D diffuseRoughnessMap;
	#endif
#endif
#ifdef USE_DISPERSION
	uniform float dispersion;
#endif
#ifdef USE_RETROREFLECTION
	uniform float retroreflectivity;
#endif
#ifdef USE_IRIDESCENCE
	uniform float iridescence;
	uniform float iridescenceIOR;
	uniform float iridescenceThicknessMinimum;
	uniform float iridescenceThicknessMaximum;
#endif
#ifdef USE_SHEEN
	uniform vec3 sheenColor;
	uniform float sheenRoughness;
	#ifdef USE_SHEEN_COLORMAP
		uniform sampler2D sheenColorMap;
	#endif
	#ifdef USE_SHEEN_ROUGHNESSMAP
		uniform sampler2D sheenRoughnessMap;
	#endif
#endif
#ifdef USE_ANISOTROPY
	uniform vec2 anisotropyVector;
	#ifdef USE_ANISOTROPYMAP
		uniform sampler2D anisotropyMap;
	#endif
#endif
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <iridescence_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_physical_pars_fragment>
#include <transmission_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <clearcoat_pars_fragment>
#include <iridescence_pars_fragment>
#include <roughnessmap_pars_fragment>
#include <metalnessmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <roughnessmap_fragment>
	#include <metalnessmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <clearcoat_normal_fragment_begin>
	#include <clearcoat_normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_physical_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 totalDiffuse = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse;
	vec3 totalSpecular = reflectedLight.directSpecular + reflectedLight.indirectSpecular;
	#include <transmission_fragment>
	vec3 outgoingLight = totalDiffuse + totalSpecular + totalEmissiveRadiance;
	#ifdef USE_SHEEN
 
		outgoingLight = outgoingLight + sheenSpecularDirect + sheenSpecularIndirect;
 
 	#endif
	#ifdef USE_CLEARCOAT
		float dotNVcc = saturate( dot( geometryClearcoatNormal, geometryViewDir ) );
		vec3 Fcc = F_Schlick( material.clearcoatF0, material.clearcoatF90, dotNVcc );
		outgoingLight = outgoingLight * ( 1.0 - material.clearcoat * Fcc ) + ( clearcoatSpecularDirect + clearcoatSpecularIndirect ) * material.clearcoat;
	#endif
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,p2=`#define TOON
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,m2=`#define TOON
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <gradientmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_toon_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_toon_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,g2=`uniform float size;
uniform float scale;
#include <common>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
#ifdef USE_POINTS_UV
	varying vec2 vUv;
	uniform mat3 uvTransform;
#endif
void main() {
	#ifdef USE_POINTS_UV
		vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	#endif
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	gl_PointSize = size;
	#ifdef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) gl_PointSize *= ( scale / - mvPosition.z );
	#endif
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <fog_vertex>
}`,y2=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <color_pars_fragment>
#include <map_particle_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_particle_fragment>
	#include <color_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,v2=`#include <common>
#include <batching_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <shadowmap_pars_vertex>
void main() {
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,_2=`uniform vec3 color;
uniform float opacity;
#include <common>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <logdepthbuf_pars_fragment>
#include <shadowmap_pars_fragment>
#include <shadowmask_pars_fragment>
void main() {
	#include <logdepthbuf_fragment>
	gl_FragColor = vec4( color, opacity * ( 1.0 - getShadowMask() ) );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,E2=`uniform float rotation;
uniform vec2 center;
#include <common>
#include <uv_pars_vertex>
#include <fog_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	vec4 mvPosition = modelViewMatrix[ 3 ];
	vec2 scale = vec2( length( modelMatrix[ 0 ].xyz ), length( modelMatrix[ 1 ].xyz ) );
	#ifndef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) scale *= - mvPosition.z;
	#endif
	vec2 alignedPosition = ( position.xy - ( center - vec2( 0.5 ) ) ) * scale;
	vec2 rotatedPosition;
	rotatedPosition.x = cos( rotation ) * alignedPosition.x - sin( rotation ) * alignedPosition.y;
	rotatedPosition.y = sin( rotation ) * alignedPosition.x + cos( rotation ) * alignedPosition.y;
	mvPosition.xy += rotatedPosition;
	gl_Position = projectionMatrix * mvPosition;
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,x2=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
}`,Je={alphahash_fragment:GO,alphahash_pars_fragment:jO,alphamap_fragment:WO,alphamap_pars_fragment:$O,alphatest_fragment:qO,alphatest_pars_fragment:XO,aomap_fragment:YO,aomap_pars_fragment:ZO,batching_pars_vertex:KO,batching_vertex:JO,begin_vertex:QO,beginnormal_vertex:eL,bsdfs:tL,iridescence_fragment:nL,bumpmap_pars_fragment:iL,clipping_planes_fragment:rL,clipping_planes_pars_fragment:sL,clipping_planes_pars_vertex:oL,clipping_planes_vertex:aL,color_fragment:cL,color_pars_fragment:lL,color_pars_vertex:uL,color_vertex:dL,common:fL,defaultnormal_vertex:hL,displacementmap_pars_vertex:pL,displacementmap_vertex:mL,emissivemap_fragment:gL,emissivemap_pars_fragment:yL,colorspace_fragment:vL,colorspace_pars_fragment:_L,envmap_fragment:EL,envmap_common_pars_fragment:xL,envmap_pars_fragment:SL,envmap_pars_vertex:ML,envmap_physical_pars_fragment:OL,envmap_vertex:bL,fog_vertex:wL,fog_pars_vertex:TL,fog_fragment:CL,fog_pars_fragment:DL,gradientmap_pars_fragment:IL,lightmap_pars_fragment:AL,lights_lambert_fragment:RL,lights_lambert_pars_fragment:NL,lights_pars_begin:PL,lights_toon_fragment:LL,lights_toon_pars_fragment:FL,lights_phong_fragment:kL,lights_phong_pars_fragment:UL,lights_physical_fragment:BL,lights_physical_pars_fragment:HL,lights_fragment_begin:VL,lights_fragment_maps:zL,lights_fragment_end:GL,lightprobes_pars_fragment:jL,logdepthbuf_fragment:WL,logdepthbuf_pars_fragment:$L,logdepthbuf_pars_vertex:qL,logdepthbuf_vertex:XL,map_fragment:YL,map_pars_fragment:ZL,map_particle_fragment:KL,map_particle_pars_fragment:JL,metalnessmap_fragment:QL,metalnessmap_pars_fragment:eF,morphinstance_vertex:tF,morphcolor_vertex:nF,morphnormal_vertex:iF,morphtarget_pars_vertex:rF,morphtarget_vertex:sF,normal_fragment_begin:oF,normal_fragment_maps:aF,normal_pars_fragment:cF,normal_pars_vertex:lF,normal_vertex:uF,normalmap_pars_fragment:dF,clearcoat_normal_fragment_begin:fF,clearcoat_normal_fragment_maps:hF,clearcoat_pars_fragment:pF,iridescence_pars_fragment:mF,opaque_fragment:gF,packing:yF,premultiplied_alpha_fragment:vF,project_vertex:_F,dithering_fragment:EF,dithering_pars_fragment:xF,roughnessmap_fragment:SF,roughnessmap_pars_fragment:MF,shadowmap_pars_fragment:bF,shadowmap_pars_vertex:wF,shadowmap_vertex:TF,shadowmask_pars_fragment:CF,skinbase_vertex:DF,skinning_pars_vertex:IF,skinning_vertex:AF,skinnormal_vertex:RF,specularmap_fragment:NF,specularmap_pars_fragment:PF,tonemapping_fragment:OF,tonemapping_pars_fragment:LF,transmission_fragment:FF,transmission_pars_fragment:kF,uv_pars_fragment:UF,uv_pars_vertex:BF,uv_vertex:HF,worldpos_vertex:VF,background_vert:zF,background_frag:GF,backgroundCube_vert:jF,backgroundCube_frag:WF,cube_vert:$F,cube_frag:qF,depth_vert:XF,depth_frag:YF,distance_vert:ZF,distance_frag:KF,equirect_vert:JF,equirect_frag:QF,linedashed_vert:e2,linedashed_frag:t2,meshbasic_vert:n2,meshbasic_frag:i2,meshlambert_vert:r2,meshlambert_frag:s2,meshmatcap_vert:o2,meshmatcap_frag:a2,meshnormal_vert:c2,meshnormal_frag:l2,meshphong_vert:u2,meshphong_frag:d2,meshphysical_vert:f2,meshphysical_frag:h2,meshtoon_vert:p2,meshtoon_frag:m2,points_vert:g2,points_frag:y2,shadow_vert:v2,shadow_frag:_2,sprite_vert:E2,sprite_frag:x2},Se={common:{diffuse:{value:new Xe(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new Ve},alphaMap:{value:null},alphaMapTransform:{value:new Ve},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new Ve}},envmap:{envMap:{value:null},envMapRotation:{value:new Ve},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98},dfgLUT:{value:null}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new Ve}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new Ve}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new Ve},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new Ve},normalScale:{value:new tt(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new Ve},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new Ve}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new Ve}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new Ve}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new Xe(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},sunLights:{value:[],properties:{direction:{},color:{}}},sunLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},sunShadowMatrix:{value:[]},sunShadowCascade:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null},probesSH:{value:[]},probesMin:{value:[]},probesMax:{value:[]},probesResolution:{value:[]}},points:{diffuse:{value:new Xe(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new Ve},alphaTest:{value:0},uvTransform:{value:new Ve}},sprite:{diffuse:{value:new Xe(16777215)},opacity:{value:1},center:{value:new tt(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new Ve},alphaMap:{value:null},alphaMapTransform:{value:new Ve},alphaTest:{value:0}}},or={basic:{uniforms:wn([Se.common,Se.specularmap,Se.envmap,Se.aomap,Se.lightmap,Se.fog]),vertexShader:Je.meshbasic_vert,fragmentShader:Je.meshbasic_frag},lambert:{uniforms:wn([Se.common,Se.specularmap,Se.envmap,Se.aomap,Se.lightmap,Se.emissivemap,Se.bumpmap,Se.normalmap,Se.displacementmap,Se.fog,Se.lights,{emissive:{value:new Xe(0)},envMapIntensity:{value:1}}]),vertexShader:Je.meshlambert_vert,fragmentShader:Je.meshlambert_frag},phong:{uniforms:wn([Se.common,Se.specularmap,Se.envmap,Se.aomap,Se.lightmap,Se.emissivemap,Se.bumpmap,Se.normalmap,Se.displacementmap,Se.fog,Se.lights,{emissive:{value:new Xe(0)},specular:{value:new Xe(1118481)},shininess:{value:30},envMapIntensity:{value:1}}]),vertexShader:Je.meshphong_vert,fragmentShader:Je.meshphong_frag},standard:{uniforms:wn([Se.common,Se.envmap,Se.aomap,Se.lightmap,Se.emissivemap,Se.bumpmap,Se.normalmap,Se.displacementmap,Se.roughnessmap,Se.metalnessmap,Se.fog,Se.lights,{emissive:{value:new Xe(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:Je.meshphysical_vert,fragmentShader:Je.meshphysical_frag},toon:{uniforms:wn([Se.common,Se.aomap,Se.lightmap,Se.emissivemap,Se.bumpmap,Se.normalmap,Se.displacementmap,Se.gradientmap,Se.fog,Se.lights,{emissive:{value:new Xe(0)}}]),vertexShader:Je.meshtoon_vert,fragmentShader:Je.meshtoon_frag},matcap:{uniforms:wn([Se.common,Se.bumpmap,Se.normalmap,Se.displacementmap,Se.fog,{matcap:{value:null}}]),vertexShader:Je.meshmatcap_vert,fragmentShader:Je.meshmatcap_frag},points:{uniforms:wn([Se.points,Se.fog]),vertexShader:Je.points_vert,fragmentShader:Je.points_frag},dashed:{uniforms:wn([Se.common,Se.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:Je.linedashed_vert,fragmentShader:Je.linedashed_frag},depth:{uniforms:wn([Se.common,Se.displacementmap]),vertexShader:Je.depth_vert,fragmentShader:Je.depth_frag},normal:{uniforms:wn([Se.common,Se.bumpmap,Se.normalmap,Se.displacementmap,{opacity:{value:1}}]),vertexShader:Je.meshnormal_vert,fragmentShader:Je.meshnormal_frag},sprite:{uniforms:wn([Se.sprite,Se.fog]),vertexShader:Je.sprite_vert,fragmentShader:Je.sprite_frag},background:{uniforms:{uvTransform:{value:new Ve},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:Je.background_vert,fragmentShader:Je.background_frag},backgroundCube:{uniforms:{envMap:{value:null},backgroundBlurriness:{value:0},backgroundIntensity:{value:1},backgroundRotation:{value:new Ve}},vertexShader:Je.backgroundCube_vert,fragmentShader:Je.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:Je.cube_vert,fragmentShader:Je.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:Je.equirect_vert,fragmentShader:Je.equirect_frag},distance:{uniforms:wn([Se.common,Se.displacementmap,{referencePosition:{value:new F},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:Je.distance_vert,fragmentShader:Je.distance_frag},shadow:{uniforms:wn([Se.lights,Se.fog,{color:{value:new Xe(0)},opacity:{value:1}}]),vertexShader:Je.shadow_vert,fragmentShader:Je.shadow_frag}};or.physical={uniforms:wn([or.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new Ve},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new Ve},clearcoatNormalScale:{value:new tt(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new Ve},diffuseRoughness:{value:0},diffuseRoughnessMap:{value:null},diffuseRoughnessMapTransform:{value:new Ve},dispersion:{value:0},retroreflectivity:{value:0},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new Ve},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new Ve},sheen:{value:0},sheenColor:{value:new Xe(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new Ve},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new Ve},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new Ve},transmissionSamplerSize:{value:new tt},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new Ve},attenuationDistance:{value:0},attenuationColor:{value:new Xe(0)},specularColor:{value:new Xe(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new Ve},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new Ve},anisotropyVector:{value:new tt},anisotropyMap:{value:null},anisotropyMapTransform:{value:new Ve}}]),vertexShader:Je.meshphysical_vert,fragmentShader:Je.meshphysical_frag};var fp={r:0,b:0,g:0},S2=new wt,Ww=new Ve;Ww.set(-1,0,0,0,1,0,0,0,1);function M2(n,e,t,i,r,s){let o=new Xe(0),a=r===!0?0:1,c,l,u=null,d=0,f=null;function h(x){let I=x.isScene===!0?x.background:null;if(I&&I.isTexture){let M=x.backgroundBlurriness>0;I=e.get(I,M)}return I}function g(x){let I=!1,M=h(x);M===null?p(o,a):M&&M.isColor&&(p(M,1),I=!0);let D=n.xr.getEnvironmentBlendMode();D==="additive"?t.buffers.color.setClear(0,0,0,1,s):D==="alpha-blend"&&t.buffers.color.setClear(0,0,0,0,s),(n.autoClear||I)&&(t.buffers.depth.setTest(!0),t.buffers.depth.setMask(!0),t.buffers.color.setMask(!0),n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil))}function E(x,I){let M=h(I);M&&M.isCubeTexture?(l===void 0&&(l=new lt(new qn(1,1,1),new ir({name:"BackgroundCubeMaterial",uniforms:ho(or.backgroundCube.uniforms),vertexShader:or.backgroundCube.vertexShader,fragmentShader:or.backgroundCube.fragmentShader,side:gn,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),l.geometry.deleteAttribute("normal"),l.geometry.deleteAttribute("uv"),l.onBeforeRender=function(D,T,y){this.matrixWorld.copyPosition(y.matrixWorld)},Object.defineProperty(l.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),i.update(l)),l.material.uniforms.envMap.value=M,l.material.uniforms.backgroundBlurriness.value=I.backgroundBlurriness,l.material.uniforms.backgroundIntensity.value=I.backgroundIntensity,l.material.uniforms.backgroundRotation.value.setFromMatrix4(S2.makeRotationFromEuler(I.backgroundRotation)).transpose(),M.isRenderTargetTexture===!1&&l.material.uniforms.backgroundRotation.value.premultiply(Ww),l.material.toneMapped=st.getTransfer(M.colorSpace)!==_t,(u!==M||d!==M.version||f!==n.toneMapping)&&(l.material.needsUpdate=!0,u=M,d=M.version,f=n.toneMapping),l.layers.enableAll(),x.unshift(l,l.geometry,l.material,0,0,null)):M&&M.isTexture&&(c===void 0&&(c=new lt(new Xn(2,2),new ir({name:"BackgroundMaterial",uniforms:ho(or.background.uniforms),vertexShader:or.background.vertexShader,fragmentShader:or.background.fragmentShader,side:ls,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),c.geometry.deleteAttribute("normal"),Object.defineProperty(c.material,"map",{get:function(){return this.uniforms.t2D.value}}),i.update(c)),c.material.uniforms.t2D.value=M,c.material.uniforms.backgroundIntensity.value=I.backgroundIntensity,c.material.toneMapped=st.getTransfer(M.colorSpace)!==_t,M.matrixAutoUpdate===!0&&M.updateMatrix(),c.material.uniforms.uvTransform.value.copy(M.matrix),(u!==M||d!==M.version||f!==n.toneMapping)&&(c.material.needsUpdate=!0,u=M,d=M.version,f=n.toneMapping),c.layers.enableAll(),x.unshift(c,c.geometry,c.material,0,0,null))}function p(x,I){x.getRGB(fp,r0(n)),t.buffers.color.setClear(fp.r,fp.g,fp.b,I,s)}function m(){l!==void 0&&(l.geometry.dispose(),l.material.dispose(),l=void 0),c!==void 0&&(c.geometry.dispose(),c.material.dispose(),c=void 0)}return{getClearColor:function(){return o},setClearColor:function(x,I=1){o.set(x),a=I,p(o,a)},getClearAlpha:function(){return a},setClearAlpha:function(x){a=x,p(o,a)},render:g,addToRenderList:E,dispose:m}}function b2(n,e){let t=n.getParameter(n.MAX_VERTEX_ATTRIBS),i={},r=f(null),s=r,o=!1;function a(L,U,$,N,j){let Z=!1,G=d(L,N,$,U);s!==G&&(s=G,l(s.object)),Z=h(L,N,$,j),Z&&g(L,N,$,j),j!==null&&e.update(j,n.ELEMENT_ARRAY_BUFFER),(Z||o)&&(o=!1,M(L,U,$,N),j!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,e.get(j).buffer))}function c(){return n.createVertexArray()}function l(L){return n.bindVertexArray(L)}function u(L){return n.deleteVertexArray(L)}function d(L,U,$,N){let j=N.wireframe===!0,Z=i[U.id];Z===void 0&&(Z={},i[U.id]=Z);let G=L.isInstancedMesh===!0?L.id:0,se=Z[G];se===void 0&&(se={},Z[G]=se);let q=se[$.id];q===void 0&&(q={},se[$.id]=q);let C=q[j];return C===void 0&&(C=f(c()),q[j]=C),C}function f(L){let U=[],$=[],N=[];for(let j=0;j<t;j++)U[j]=0,$[j]=0,N[j]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:U,enabledAttributes:$,attributeDivisors:N,object:L,attributes:{},index:null}}function h(L,U,$,N){let j=s.attributes,Z=U.attributes,G=0,se=$.getAttributes();for(let q in se)if(se[q].location>=0){let w=j[q],ee=Z[q];if(ee===void 0&&(q==="instanceMatrix"&&L.instanceMatrix&&(ee=L.instanceMatrix),q==="instanceColor"&&L.instanceColor&&(ee=L.instanceColor)),w===void 0||w.attribute!==ee||ee&&w.data!==ee.data)return!0;G++}return s.attributesNum!==G||s.index!==N}function g(L,U,$,N){let j={},Z=U.attributes,G=0,se=$.getAttributes();for(let q in se)if(se[q].location>=0){let w=Z[q];w===void 0&&(q==="instanceMatrix"&&L.instanceMatrix&&(w=L.instanceMatrix),q==="instanceColor"&&L.instanceColor&&(w=L.instanceColor));let ee={};ee.attribute=w,w&&w.data&&(ee.data=w.data),j[q]=ee,G++}s.attributes=j,s.attributesNum=G,s.index=N}function E(){let L=s.newAttributes;for(let U=0,$=L.length;U<$;U++)L[U]=0}function p(L){m(L,0)}function m(L,U){let $=s.newAttributes,N=s.enabledAttributes,j=s.attributeDivisors;$[L]=1,N[L]===0&&(n.enableVertexAttribArray(L),N[L]=1),j[L]!==U&&(n.vertexAttribDivisor(L,U),j[L]=U)}function x(){let L=s.newAttributes,U=s.enabledAttributes;for(let $=0,N=U.length;$<N;$++)U[$]!==L[$]&&(n.disableVertexAttribArray($),U[$]=0)}function I(L,U,$,N,j,Z,G){G===!0?n.vertexAttribIPointer(L,U,$,j,Z):n.vertexAttribPointer(L,U,$,N,j,Z)}function M(L,U,$,N){E();let j=N.attributes,Z=$.getAttributes(),G=U.defaultAttributeValues;for(let se in Z){let q=Z[se];if(q.location>=0){let C=j[se];if(C===void 0&&(se==="instanceMatrix"&&L.instanceMatrix&&(C=L.instanceMatrix),se==="instanceColor"&&L.instanceColor&&(C=L.instanceColor)),C!==void 0){let w=C.normalized,ee=C.itemSize,le=e.get(C);if(le===void 0)continue;let H=le.buffer,te=le.type,ie=le.bytesPerElement,re=te===n.INT||te===n.UNSIGNED_INT||C.gpuType===Ih;if(C.isInterleavedBufferAttribute){let ne=C.data,be=ne.isInterleavedBuffer===!0?ne.stride:ne.itemSize,$e=C.offset;if(ne.isInstancedInterleavedBuffer||ne.isInstancedBufferAttribute){for(let Ee=0;Ee<q.locationSize;Ee++)m(q.location+Ee,ne.meshPerAttribute);L.isInstancedMesh!==!0&&N._maxInstanceCount===void 0&&(N._maxInstanceCount=ne.meshPerAttribute*ne.count)}else for(let Ee=0;Ee<q.locationSize;Ee++)p(q.location+Ee);n.bindBuffer(n.ARRAY_BUFFER,H);for(let Ee=0;Ee<q.locationSize;Ee++)I(q.location+Ee,ee/q.locationSize,te,w,be*ie,($e+ee/q.locationSize*Ee)*ie,re)}else{if(C.isInstancedBufferAttribute){for(let ne=0;ne<q.locationSize;ne++)m(q.location+ne,C.meshPerAttribute);L.isInstancedMesh!==!0&&N._maxInstanceCount===void 0&&(N._maxInstanceCount=C.meshPerAttribute*C.count)}else for(let ne=0;ne<q.locationSize;ne++)p(q.location+ne);n.bindBuffer(n.ARRAY_BUFFER,H);for(let ne=0;ne<q.locationSize;ne++)I(q.location+ne,ee/q.locationSize,te,w,ee*ie,ee/q.locationSize*ne*ie,re)}}else if(G!==void 0){let w=G[se];if(w!==void 0)switch(w.length){case 2:n.vertexAttrib2fv(q.location,w);break;case 3:n.vertexAttrib3fv(q.location,w);break;case 4:n.vertexAttrib4fv(q.location,w);break;default:n.vertexAttrib1fv(q.location,w)}}}}x()}function D(){k();for(let L in i){let U=i[L];for(let $ in U){let N=U[$];for(let j in N){let Z=N[j];for(let G in Z)u(Z[G].object),delete Z[G];delete N[j]}}delete i[L]}}function T(L){if(i[L.id]===void 0)return;let U=i[L.id];for(let $ in U){let N=U[$];for(let j in N){let Z=N[j];for(let G in Z)u(Z[G].object),delete Z[G];delete N[j]}}delete i[L.id]}function y(L){for(let U in i){let $=i[U];for(let N in $){let j=$[N];if(j[L.id]===void 0)continue;let Z=j[L.id];for(let G in Z)u(Z[G].object),delete Z[G];delete j[L.id]}}}function S(L){for(let U in i){let $=i[U],N=L.isInstancedMesh===!0?L.id:0,j=$[N];if(j!==void 0){for(let Z in j){let G=j[Z];for(let se in G)u(G[se].object),delete G[se];delete j[Z]}delete $[N],Object.keys($).length===0&&delete i[U]}}}function k(){P(),o=!0,s!==r&&(s=r,l(s.object))}function P(){r.geometry=null,r.program=null,r.wireframe=!1}return{setup:a,reset:k,resetDefaultState:P,dispose:D,releaseStatesOfGeometry:T,releaseStatesOfObject:S,releaseStatesOfProgram:y,initAttributes:E,enableAttribute:p,disableUnusedAttributes:x}}function w2(n,e,t){let i;function r(c){i=c}function s(c,l){n.drawArrays(i,c,l),t.update(l,i,1)}function o(c,l,u){u!==0&&(n.drawArraysInstanced(i,c,l,u),t.update(l,i,u))}function a(c,l,u){if(u===0)return;e.get("WEBGL_multi_draw").multiDrawArraysWEBGL(i,c,0,l,0,u);let f=0;for(let h=0;h<u;h++)f+=l[h];t.update(f,i,1)}this.setMode=r,this.render=s,this.renderInstances=o,this.renderMultiDraw=a}function T2(n,e,t,i){let r;function s(){if(r!==void 0)return r;if(e.has("EXT_texture_filter_anisotropic")===!0){let y=e.get("EXT_texture_filter_anisotropic");r=n.getParameter(y.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else r=0;return r}function o(y){return!(y!==Vi&&i.convert(y)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_FORMAT))}function a(y){let S=y===Hi&&(e.has("EXT_color_buffer_half_float")||e.has("EXT_color_buffer_float"));return!(y!==Yn&&y!==_i&&!S&&i.convert(y)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_TYPE))}function c(y){if(y==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";y="mediump"}return y==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let l=t.precision!==void 0?t.precision:"highp",u=c(l);u!==l&&(ke("WebGLRenderer:",l,"not supported, using",u,"instead."),l=u);let d=t.reversedDepthBuffer===!0&&e.has("EXT_clip_control"),f=t.logarithmicDepthBuffer===!0&&d===!1;t.reversedDepthBuffer===!0&&d===!1&&ke("WebGLRenderer: Unable to use reversed depth buffer due to missing EXT_clip_control extension. Fallback to default depth buffer."),t.logarithmicDepthBuffer===!0&&d===!0&&ke("WebGLRenderer: Logarithmic depth buffer is ignored when reversed depth buffer is enabled.");let h=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),g=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),E=n.getParameter(n.MAX_TEXTURE_SIZE),p=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),m=n.getParameter(n.MAX_VERTEX_ATTRIBS),x=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),I=n.getParameter(n.MAX_VARYING_VECTORS),M=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),D=n.getParameter(n.MAX_SAMPLES),T=n.getParameter(n.SAMPLES);return{isWebGL2:!0,getMaxAnisotropy:s,getMaxPrecision:c,textureFormatReadable:o,textureTypeReadable:a,precision:l,logarithmicDepthBuffer:f,reversedDepthBuffer:d,maxTextures:h,maxVertexTextures:g,maxTextureSize:E,maxCubemapSize:p,maxAttributes:m,maxVertexUniforms:x,maxVaryings:I,maxFragmentUniforms:M,maxSamples:D,samples:T}}function C2(n){let e=this,t=null,i=0,r=!1,s=!1,o=new Fi,a=new Ve,c={value:null,needsUpdate:!1};this.uniform=c,this.numPlanes=0,this.numIntersection=0,this.init=function(d,f){let h=d.length!==0||f||i!==0||r;return r=f,i=d.length,h},this.beginShadows=function(){s=!0,u(null)},this.endShadows=function(){s=!1},this.setGlobalState=function(d,f){t=u(d,f,0)},this.setState=function(d,f,h){let g=d.clippingPlanes,E=d.clipIntersection,p=d.clipShadows,m=n.get(d);if(!r||g===null||g.length===0||s&&!p)s?u(null):l();else{let x=s?0:i,I=x*4,M=m.clippingState||null;c.value=M,M=u(g,f,I,h);for(let D=0;D!==I;++D)M[D]=t[D];m.clippingState=M,this.numIntersection=E?this.numPlanes:0,this.numPlanes+=x}};function l(){c.value!==t&&(c.value=t,c.needsUpdate=i>0),e.numPlanes=i,e.numIntersection=0}function u(d,f,h,g){let E=d!==null?d.length:0,p=null;if(E!==0){if(p=c.value,g!==!0||p===null){let m=h+E*4,x=f.matrixWorldInverse;a.getNormalMatrix(x),(p===null||p.length<m)&&(p=new Float32Array(m));for(let I=0,M=h;I!==E;++I,M+=4)o.copy(d[I]).applyMatrix4(x,a),o.normal.toArray(p,M),p[M+3]=o.constant}c.value=p,c.needsUpdate=!0}return e.numPlanes=E,e.numIntersection=0,p}}var $l=class extends ii{constructor(e=1,t={}){super(e,e,t),this.isWebGLCubeRenderTarget=!0;let i={width:e,height:e,depth:1},r=[i,i,i,i,i,i];this.texture=new Ml(r),this._setTextureOptions(t),this.texture.isRenderTargetTexture=!0}fromEquirectangularTexture(e,t){this.texture.type=t.type,this.texture.colorSpace=t.colorSpace,this.texture.generateMipmaps=t.generateMipmaps,this.texture.minFilter=t.minFilter,this.texture.magFilter=t.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

				varying vec3 vWorldDirection;

				vec3 transformDirection( in vec3 dir, in mat4 matrix ) {

					return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );

				}

				void main() {

					vWorldDirection = transformDirection( position, modelMatrix );

					#include <begin_vertex>
					#include <project_vertex>

				}
			`,fragmentShader:`

				uniform sampler2D tEquirect;

				varying vec3 vWorldDirection;

				#include <common>

				void main() {

					vec3 direction = normalize( vWorldDirection );

					vec2 sampleUV = equirectUv( direction );

					gl_FragColor = texture2D( tEquirect, sampleUV );

				}
			`},r=new qn(5,5,5),s=new ir({name:"CubemapFromEquirect",uniforms:ho(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:gn,blending:co});s.uniforms.tEquirect.value=t;let o=new lt(r,s),a=t.minFilter;return t.minFilter===Ir&&(t.minFilter=On),new ja(1,10,this).update(e,o),t.minFilter=a,o.geometry.dispose(),o.material.dispose(),this}clear(e,t=!0,i=!0,r=!0){let s=e.getRenderTarget();for(let o=0;o<6;o++)e.setRenderTarget(this,o),e.clear(t,i,r);e.setRenderTarget(s)}},Mw=256,D2=3,I2=20,$w=256,qw=16,A2=3,R2=new F,N2=new Xe,Ka=class n{constructor(e){this._renderer=e,this._cubeSize=0,this._sourceTarget=null,this._cubeCamera=new ja(1,10,null),this._boxMesh=new lt(new qn(5,5,5),null),this._cubemapMaterial=null,this._equirectMaterial=null,this._blurMaterial=null,this._ggxMaterial=null,this._integrationMaterial=null}fromScene(e,t=0,i=.1,r=100,s={}){let{size:o=256,position:a=R2}=s,c=this._renderer;this._setSize(o);let l=this._allocateTarget(),u=this._getSourceTarget(!0);t>0&&(u.texture.mipmapsAutoUpdate=!1);let d=c.autoClear,f=c.autoClearColor,h=c.autoClearDepth,g=c.autoClearStencil,E=e.background;c.autoClear=!0,c.autoClearColor=!0,c.autoClearDepth=!0,c.autoClearStencil=!0,E===null&&(e.background=c.getClearColor(N2));let p=new ja(i,r,u);return p.position.copy(a),p.update(c,e),c.autoClear=d,c.autoClearColor=f,c.autoClearDepth=h,c.autoClearStencil=g,e.background=E,t>0&&(u.texture.mipmapsAutoUpdate=!0,this._blur(l,t)),this._applyPMREM(l),l}fromEquirectangular(e,t=null){return this._fromTexture(e,t)}fromCubemap(e,t=null){return this._fromTexture(e,t)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=Tw(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=ww(),this._compileMaterial(this._equirectMaterial))}dispose(){this._sourceTarget!==null&&this._sourceTarget.dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose(),this._blurMaterial!==null&&this._blurMaterial.dispose(),this._ggxMaterial!==null&&this._ggxMaterial.dispose(),this._integrationMaterial!==null&&this._integrationMaterial.dispose(),this._boxMesh.geometry.dispose()}static lodToRoughness(e,t){return t>0?1-Math.sqrt(1-e/t):0}_setSize(e){this._cubeSize=Math.max(Mw,t0(e))}_fromTexture(e,t){e.mapping===uo||e.mapping===qa?this._setSize(e.image.length===0?Mw:e.image[0].width||e.image[0].image.width):this._setSize(e.image.width/4);let i=t||this._allocateTarget();return this._textureToCubemap(e),this._applyPMREM(i),i}_allocateTarget(){let e=this._cubeSize,t=bw(e,!1,!1),i=Math.log2(e)-D2;for(let r=0;r<=i;r++)t.texture.mipmaps.push({width:e>>r,height:e>>r});return t.texture.name="PMREM",t.texture.isPMREMTexture=!0,t}_getSourceTarget(e=!1){let t=this._cubeSize,i=this._sourceTarget;return(i===null||i.width!==t||e&&i.depthBuffer===!1)&&(i!==null&&i.dispose(),this._sourceTarget=bw(t,!0,e)),this._sourceTarget}_compileMaterial(e){this._boxMesh.material=e,this._renderer.compile(this._boxMesh,this._cubeCamera.children[0])}_renderCube(e,t,i){let r=this._boxMesh,s=this._cubeCamera;r.material=i,s.renderTarget=e,s.activeMipmapLevel=t;let o=e.width>>t;e.viewport.set(0,0,o,o),s.update(this._renderer,r),e.viewport.set(0,0,e.width,e.height)}_textureToCubemap(e){let t;e.mapping===uo||e.mapping===qa?(this._cubemapMaterial===null&&(this._cubemapMaterial=Tw()),t=this._cubemapMaterial,t.uniforms.flipEnvMap.value=e.isRenderTargetTexture===!1?-1:1):(this._equirectMaterial===null&&(this._equirectMaterial=ww()),t=this._equirectMaterial),t.uniforms.envMap.value=e,this._renderCube(this._getSourceTarget(),0,t)}_applyPMREM(e){this._ggxMaterial===null&&(this._ggxMaterial=P2(),this._integrationMaterial=O2());let t=this._cubeSize,i=e.texture.mipmaps.length-1,r=this._ggxMaterial.uniforms;r.envMap.value=this._sourceTarget.texture;let s=this._integrationMaterial.uniforms;s.envMap.value=this._sourceTarget.texture,s.sourceLod.value=Math.log2(t/qw);for(let o=0;o<=i;o++){let a=n.lodToRoughness(o,i);if(o>i-A2)s.roughness.value=a,this._renderCube(e,o,this._integrationMaterial);else{let c=a>0?Math.log2(t)+.5*Math.log2(6/($w*Math.pow(a,4)))+.5:0;r.roughness.value=a,r.lodBias.value=c,this._renderCube(e,o,this._ggxMaterial)}}}_blur(e,t){this._blurMaterial===null&&(this._blurMaterial=L2());let i=this._blurMaterial,r=i.uniforms,s=this._sourceTarget;r.sigma.value=Math.min(t,Math.PI)/Math.SQRT2,r.envMap.value=s.texture,this._renderCube(e,0,i),r.envMap.value=e.texture,this._renderCube(s,0,i)}};function bw(n,e,t){return new $l(n,{minFilter:Ir,generateMipmaps:e,type:Hi,colorSpace:hl,depthBuffer:t})}function ql(n,e,t){return new ir({name:n,uniforms:e,vertexShader:Je.cube_vert,fragmentShader:t,side:gn,blending:co,depthTest:!1,depthWrite:!1})}function P2(){return ql("PMREMGGXConvolution",{envMap:{value:null},roughness:{value:0},lodBias:{value:0}},`

		#define GGX_SAMPLES ${$w}u

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float roughness;
		uniform float lodBias;

		#include <common>

		// Van der Corput radical inverse
		float radicalInverse_VdC( uint bits ) {

			bits = ( bits << 16u ) | ( bits >> 16u );
			bits = ( ( bits & 0x55555555u ) << 1u ) | ( ( bits & 0xAAAAAAAAu ) >> 1u );
			bits = ( ( bits & 0x33333333u ) << 2u ) | ( ( bits & 0xCCCCCCCCu ) >> 2u );
			bits = ( ( bits & 0x0F0F0F0Fu ) << 4u ) | ( ( bits & 0xF0F0F0F0u ) >> 4u );
			bits = ( ( bits & 0x00FF00FFu ) << 8u ) | ( ( bits & 0xFF00FF00u ) >> 8u );
			return float( bits ) * 2.3283064365386963e-10; // / 0x100000000

		}

		// Hammersley sequence
		vec2 hammersley( uint i, uint N ) {

			return vec2( float( i ) / float( N ), radicalInverse_VdC( i ) );

		}

		void main() {

			vec3 N = normalize( vWorldDirection );

			// For very low roughness, just sample the environment directly
			if ( roughness < 0.001 ) {

				gl_FragColor = vec4( textureLod( envMap, N, 0.0 ).rgb, 1.0 );
				return;

			}

			float alpha = roughness * roughness;
			float alpha2 = alpha * alpha;

			// Tangent space basis for VNDF sampling
			vec3 up = abs( N.z ) < 0.999 ? vec3( 0.0, 0.0, 1.0 ) : vec3( 1.0, 0.0, 0.0 );
			vec3 tangent = normalize( cross( up, N ) );
			vec3 bitangent = cross( N, tangent );

			vec3 prefilteredColor = vec3( 0.0 );
			float totalWeight = 0.0;

			for ( uint i = 0u; i < GGX_SAMPLES; i ++ ) {

				vec2 Xi = hammersley( i, GGX_SAMPLES );

				// With V = N, sample the reflected direction directly.
				float invQ = 1.0 / ( 1.0 - Xi.x + alpha2 * Xi.x );
				float NdotL = ( 1.0 - Xi.x - alpha2 * Xi.x ) * invQ;

				if ( NdotL > 0.0 ) {

					float phi = 2.0 * PI * Xi.y;
					float sinTheta = 2.0 * alpha * sqrt( Xi.x * ( 1.0 - Xi.x ) ) * invQ;
					vec3 L = N * NdotL + ( tangent * cos( phi ) + bitangent * sin( phi ) ) * sinTheta;

					// Match the source mip to the sample's solid angle. The terms
					// independent of the sample are precomputed in lodBias.
					float d = alpha2 * invQ;
					float lod = max( log2( d ) + lodBias, 0.0 );

					// Weight by NdotL for the split-sum approximation
					prefilteredColor += textureLod( envMap, L, lod ).rgb * NdotL;
					totalWeight += NdotL;

				}

			}

			gl_FragColor = vec4( prefilteredColor / totalWeight, 1.0 );

		}
	`)}function O2(){return ql("PMREMGGXIntegration",{envMap:{value:null},roughness:{value:0},sourceLod:{value:0},sourceSize:{value:qw}},`

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float roughness;
		uniform float sourceLod;
		uniform int sourceSize;

		void main() {

			vec3 N = normalize( vWorldDirection );

			float alpha = roughness * roughness;
			float alpha2 = alpha * alpha;

			float texelSize = 2.0 / float( sourceSize );

			vec3 prefilteredColor = vec3( 0.0 );
			float totalWeight = 0.0;

			// Pair opposite texels: only the one in N's hemisphere contributes.
			for ( int face = 0; face < 3; face ++ ) {

				for ( int y = 0; y < sourceSize; y ++ ) {

					for ( int x = 0; x < sourceSize; x ++ ) {

						vec2 uv = ( vec2( x, y ) + 0.5 ) * texelSize - 1.0;
						vec3 texelDirection = face == 0 ? vec3( 1.0, uv ) : ( face == 1 ? vec3( uv.x, 1.0, uv.y ) : vec3( uv, 1.0 ) );

						float invDistance = inversesqrt( 1.0 + dot( uv, uv ) );
						float NdotL = dot( N, texelDirection );
						texelDirection *= NdotL < 0.0 ? - 1.0 : 1.0;
						NdotL = abs( NdotL ) * invDistance;

						// With V = N, NdotH squared is ( 1 + NdotL ) / 2. Common factors
						// in the GGX distribution and texel solid angle cancel when normalized.
						float d = 1.0 + alpha2 + ( alpha2 - 1.0 ) * NdotL;
						float weight = NdotL * invDistance * invDistance * invDistance / ( d * d );

						prefilteredColor += textureLod( envMap, texelDirection, sourceLod ).rgb * weight;
						totalWeight += weight;

					}

				}

			}

			gl_FragColor = vec4( prefilteredColor / totalWeight, 1.0 );

		}
	`)}function L2(){return ql("PMREMSphericalGaussianBlur",{envMap:{value:null},sigma:{value:0}},`

		#define SAMPLES ${I2}
		#define GOLDEN_ANGLE 2.39996322973

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float sigma;

		#include <common>

		void main() {

			vec3 outputDirection = normalize( vWorldDirection );

			vec3 up = abs( outputDirection.z ) < 0.999 ? vec3( 0.0, 0.0, 1.0 ) : vec3( 1.0, 0.0, 0.0 );
			vec3 tangent = normalize( cross( up, outputDirection ) );
			vec3 bitangent = cross( outputDirection, tangent );

			// Truncate the kernel at three standard deviations or at the antipode.
			float thetaMax = min( 3.0 * sigma, PI );
			float truncation = 1.0 - exp( - 0.5 * thetaMax * thetaMax / ( sigma * sigma ) );

			vec3 accumColor = vec3( 0.0 );
			float accumWeight = 0.0;

			for ( int i = 0; i < SAMPLES; i ++ ) {

				// Stratified inverse-CDF sampling of the Gaussian, placed on a golden-angle spiral.
				float stratum = ( float( i ) + 0.5 ) / float( SAMPLES );
				float theta = sigma * sqrt( - 2.0 * log( 1.0 - stratum * truncation ) );
				float phi = float( i ) * GOLDEN_ANGLE;

				vec3 offset = cos( phi ) * tangent + sin( phi ) * bitangent;
				vec3 sampleDirection = cos( theta ) * outputDirection + sin( theta ) * offset;

				// Correct the planar sample density to solid angle.
				float weight = sin( theta ) / theta;

				accumColor += weight * textureLod( envMap, sampleDirection, 0.0 ).rgb;
				accumWeight += weight;

			}

			gl_FragColor = vec4( accumColor / accumWeight, 1.0 );

		}
	`)}function ww(){return ql("PMREMEquirectangularToCubemap",{envMap:{value:null}},`

		varying vec3 vWorldDirection;

		uniform sampler2D envMap;

		#include <common>

		void main() {

			// Average four subpixel samples to preserve small, bright features.
			vec3 direction = normalize( vWorldDirection );
			vec3 dx = dFdx( direction ) * 0.25;
			vec3 dy = dFdy( direction ) * 0.25;

			vec3 color = textureLod( envMap, equirectUv( normalize( direction - dx - dy ) ), 0.0 ).rgb;
			color += textureLod( envMap, equirectUv( normalize( direction + dx - dy ) ), 0.0 ).rgb;
			color += textureLod( envMap, equirectUv( normalize( direction - dx + dy ) ), 0.0 ).rgb;
			color += textureLod( envMap, equirectUv( normalize( direction + dx + dy ) ), 0.0 ).rgb;
			gl_FragColor = vec4( color * 0.25, 1.0 );

		}
	`)}function Tw(){return ql("PMREMCubemapToCubemap",{envMap:{value:null},flipEnvMap:{value:-1}},`

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float flipEnvMap;

		void main() {

			gl_FragColor = vec4( textureCube( envMap, vec3( flipEnvMap * vWorldDirection.x, vWorldDirection.yz ) ).rgb, 1.0 );

		}
	`)}function F2(n){let e=new WeakMap,t=new WeakMap,i=null;function r(f,h=!1){return f==null?null:h?o(f):s(f)}function s(f){if(f&&f.isTexture){let h=f.mapping;if(h===Th||h===Ch)if(e.has(f)){let g=e.get(f).texture;return a(g,f.mapping)}else{let g=f.image;if(g&&g.height>0){let E=new $l(g.height);return E.fromEquirectangularTexture(n,f),e.set(f,E),f.addEventListener("dispose",l),a(E.texture,f.mapping)}else return null}}return f}function o(f){if(f&&f.isTexture&&f.isPMREMTexture!==!0){let h=f.mapping,g=h===Th||h===Ch,E=h===uo||h===qa;if(g||E){let p=t.get(f),m=p!==void 0?p.texture.pmremVersion:0;if(f.isRenderTargetTexture&&f.pmremVersion!==m)return i===null&&(i=new Ka(n)),p=g?i.fromEquirectangular(f,p):i.fromCubemap(f,p),p.texture.pmremVersion=f.pmremVersion,t.set(f,p),p.texture;if(p!==void 0)return p.texture;{let x=f.image;return g&&x&&x.height>0||E&&x&&c(x)?(i===null&&(i=new Ka(n)),p=g?i.fromEquirectangular(f):i.fromCubemap(f),p.texture.pmremVersion=f.pmremVersion,t.set(f,p),f.addEventListener("dispose",u),p.texture):null}}}return f}function a(f,h){return h===Th?f.mapping=uo:h===Ch&&(f.mapping=qa),f}function c(f){let h=0,g=6;for(let E=0;E<g;E++)f[E]!==void 0&&h++;return h===g}function l(f){let h=f.target;h.removeEventListener("dispose",l);let g=e.get(h);g!==void 0&&(e.delete(h),g.dispose())}function u(f){let h=f.target;h.removeEventListener("dispose",u);let g=t.get(h);g!==void 0&&(t.delete(h),g.dispose())}function d(){e=new WeakMap,t=new WeakMap,i!==null&&(i.dispose(),i=null)}return{get:r,dispose:d}}function k2(n){let e={};function t(i){if(e[i]!==void 0)return e[i];let r=n.getExtension(i);return e[i]=r,r}return{has:function(i){return t(i)!==null},init:function(){t("EXT_color_buffer_float"),t("WEBGL_clip_cull_distance"),t("OES_texture_float_linear"),t("EXT_color_buffer_half_float"),t("WEBGL_multisampled_render_to_texture"),t("WEBGL_render_shared_exponent")},get:function(i){let r=t(i);return r===null&&ll("WebGLRenderer: "+i+" extension not supported."),r}}}function U2(n,e,t,i){let r={},s=new WeakMap,o=new FinalizationRegistry(g=>delete r[g]);function a(g){c(g.target)}function c(g){g.index!==null&&e.remove(g.index);for(let p in g.attributes)e.remove(g.attributes[p]);g.removeEventListener("dispose",a),delete r[g.id],o.unregister(g);let E=s.get(g);E&&(e.remove(E),s.delete(g)),i.releaseStatesOfGeometry(g),g.isInstancedBufferGeometry===!0&&delete g._maxInstanceCount,t.memory.geometries--}function l(g,E){return r[E.id]!==void 0||(E.addEventListener("dispose",a),r[E.id]=new WeakRef(E),o.register(E,E.id,E),t.memory.geometries++),E}function u(g){let E=g.attributes;for(let p in E)e.update(E[p],n.ARRAY_BUFFER)}function d(g){let E=g.index,p=g.attributes.position,m=0;if(p===void 0)return;let x=E!==null?E.array.length:p.array.length/3-1,I=p.count>=65535?_l:vl,M=new I(Math.ceil(x/3)*6,1),D=M.array;if(E!==null){let y=E.array;m=E.version;for(let S=0,k=0;S<x;S+=3){let P=y[S+0],L=y[S+1],U=y[S+2];D[k++]=P,D[k++]=L,D[k++]=L,D[k++]=U,D[k++]=U,D[k++]=P}}else{m=p.version;for(let y=0,S=0;y<x;y+=3){let k=y+0,P=y+1,L=y+2;D[S++]=k,D[S++]=P,D[S++]=P,D[S++]=L,D[S++]=L,D[S++]=k}}M.version=m;let T=s.get(g);T&&e.remove(T),s.set(g,M)}function f(g){let E=s.get(g);if(E){let p=g.index;p!==null&&E.version<p.version&&d(g)}else d(g);return s.get(g)}function h(){for(let g in r){let E=r[g].deref();E!==void 0&&c(E)}}return{get:l,update:u,getWireframeAttribute:f,dispose:h}}function B2(n,e,t){let i;function r(d){i=d}let s,o;function a(d){s=d.type,o=d.bytesPerElement}function c(d,f){n.drawElements(i,f,s,d*o),t.update(f,i,1)}function l(d,f,h){h!==0&&(n.drawElementsInstanced(i,f,s,d*o,h),t.update(f,i,h))}function u(d,f,h){if(h===0)return;e.get("WEBGL_multi_draw").multiDrawElementsWEBGL(i,f,0,s,d,0,h);let E=0;for(let p=0;p<h;p++)E+=f[p];t.update(E,i,1)}this.setMode=r,this.setIndex=a,this.render=c,this.renderInstances=l,this.renderMultiDraw=u}function H2(n){let e={geometries:0,textures:0},t={frame:0,calls:0,triangles:0,points:0,lines:0};function i(s,o,a){switch(t.calls++,o){case n.TRIANGLES:t.triangles+=a*(s/3);break;case n.LINES:t.lines+=a*(s/2);break;case n.LINE_STRIP:t.lines+=a*(s-1);break;case n.LINE_LOOP:t.lines+=a*s;break;case n.POINTS:t.points+=a*s;break;default:He("WebGLInfo: Unknown draw mode:",o);break}}function r(){t.calls=0,t.triangles=0,t.points=0,t.lines=0}return{memory:e,render:t,programs:null,autoReset:!0,reset:r,update:i}}function V2(n,e,t){let i=new WeakMap,r=new Lt;function s(o,a,c){let l=o.morphTargetInfluences,u=a.morphAttributes.position||a.morphAttributes.normal||a.morphAttributes.color,d=u!==void 0?u.length:0,f=i.get(a);if(f===void 0||f.count!==d){let P=function(){S.dispose(),i.delete(a),a.removeEventListener("dispose",P)};var h=P;f!==void 0&&f.texture.dispose();let g=a.morphAttributes.position!==void 0,E=a.morphAttributes.normal!==void 0,p=a.morphAttributes.color!==void 0,m=a.morphAttributes.position||[],x=a.morphAttributes.normal||[],I=a.morphAttributes.color||[],M=0;g===!0&&(M=1),E===!0&&(M=2),p===!0&&(M=3);let D=a.attributes.position.count*M,T=1;D>e.maxTextureSize&&(T=Math.ceil(D/e.maxTextureSize),D=e.maxTextureSize);let y=new Float32Array(D*T*4*d),S=new ml(y,D,T,d);S.type=_i,S.needsUpdate=!0;let k=M*4;for(let L=0;L<d;L++){let U=m[L],$=x[L],N=I[L],j=D*T*4*L;for(let Z=0;Z<U.count;Z++){let G=Z*k;g===!0&&(r.fromBufferAttribute(U,Z),y[j+G+0]=r.x,y[j+G+1]=r.y,y[j+G+2]=r.z,y[j+G+3]=0),E===!0&&(r.fromBufferAttribute($,Z),y[j+G+4]=r.x,y[j+G+5]=r.y,y[j+G+6]=r.z,y[j+G+7]=0),p===!0&&(r.fromBufferAttribute(N,Z),y[j+G+8]=r.x,y[j+G+9]=r.y,y[j+G+10]=r.z,y[j+G+11]=N.itemSize===4?r.w:1)}}f={count:d,texture:S,size:new tt(D,T)},i.set(a,f),a.addEventListener("dispose",P)}if(o.isInstancedMesh===!0&&o.morphTexture!==null)c.getUniforms().setValue(n,"morphTexture",o.morphTexture,t);else{let g=0;for(let p=0;p<l.length;p++)g+=l[p];let E=a.morphTargetsRelative?1:1-g;c.getUniforms().setValue(n,"morphTargetBaseInfluence",E),c.getUniforms().setValue(n,"morphTargetInfluences",l)}c.getUniforms().setValue(n,"morphTargetsTexture",f.texture,t),c.getUniforms().setValue(n,"morphTargetsTextureSize",f.size)}return{update:s}}function z2(n,e,t,i,r){let s=new WeakMap;function o(l){let u=r.render.frame,d=l.geometry,f=e.get(l,d);if(s.get(f)!==u&&(e.update(f),s.set(f,u)),l.isInstancedMesh&&(l.hasEventListener("dispose",c)===!1&&l.addEventListener("dispose",c),s.get(l)!==u&&(t.update(l.instanceMatrix,n.ARRAY_BUFFER),l.instanceColor!==null&&t.update(l.instanceColor,n.ARRAY_BUFFER),s.set(l,u))),l.isSkinnedMesh){let h=l.skeleton;s.get(h)!==u&&(h.update(),s.set(h,u))}return f}function a(){s=new WeakMap}function c(l){let u=l.target;u.removeEventListener("dispose",c),i.releaseStatesOfObject(u),t.remove(u.instanceMatrix),u.instanceColor!==null&&t.remove(u.instanceColor)}return{update:o,dispose:a}}var G2={[Fv]:"LINEAR_TONE_MAPPING",[kv]:"REINHARD_TONE_MAPPING",[Uv]:"CINEON_TONE_MAPPING",[Ll]:"ACES_FILMIC_TONE_MAPPING",[Hv]:"AGX_TONE_MAPPING",[Vv]:"NEUTRAL_TONE_MAPPING",[Bv]:"CUSTOM_TONE_MAPPING"};function j2(n,e,t,i,r,s){let o=new ii(e,t,{type:n,depthBuffer:r,stencilBuffer:s,samples:i?4:0,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,resolveDepthBuffer:!1,resolveStencilBuffer:!1}),a=null,c=null,l=null,u=new Ln;u.setAttribute("position",new Ot([-1,3,0,-1,-1,0,3,-1,0],3)),u.setAttribute("uv",new Ot([0,2,0,0,2,0],2));let d=new dh({uniforms:{tDiffuse:{value:null}},vertexShader:`
			precision highp float;

			uniform mat4 modelViewMatrix;
			uniform mat4 projectionMatrix;

			attribute vec3 position;
			attribute vec2 uv;

			varying vec2 vUv;

			void main() {
				vUv = uv;
				gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
			}`,fragmentShader:`
			precision highp float;

			uniform sampler2D tDiffuse;

			varying vec2 vUv;

			#include <tonemapping_pars_fragment>
			#include <colorspace_pars_fragment>

			void main() {
				gl_FragColor = texture2D( tDiffuse, vUv );

				#ifdef LINEAR_TONE_MAPPING
					gl_FragColor.rgb = LinearToneMapping( gl_FragColor.rgb );
				#elif defined( REINHARD_TONE_MAPPING )
					gl_FragColor.rgb = ReinhardToneMapping( gl_FragColor.rgb );
				#elif defined( CINEON_TONE_MAPPING )
					gl_FragColor.rgb = CineonToneMapping( gl_FragColor.rgb );
				#elif defined( ACES_FILMIC_TONE_MAPPING )
					gl_FragColor.rgb = ACESFilmicToneMapping( gl_FragColor.rgb );
				#elif defined( AGX_TONE_MAPPING )
					gl_FragColor.rgb = AgXToneMapping( gl_FragColor.rgb );
				#elif defined( NEUTRAL_TONE_MAPPING )
					gl_FragColor.rgb = NeutralToneMapping( gl_FragColor.rgb );
				#elif defined( CUSTOM_TONE_MAPPING )
					gl_FragColor.rgb = CustomToneMapping( gl_FragColor.rgb );
				#endif

				#ifdef SRGB_TRANSFER
					gl_FragColor = sRGBTransferOETF( gl_FragColor );
				#endif
			}`,depthTest:!1,depthWrite:!1}),f=new lt(u,d),h=new Ol(-1,1,1,-1,0,1),g=null,E=null,p=!1,m,x=null,I=[],M=!1;this.setSize=function(D,T){o.setSize(D,T),a!==null&&a.setSize(D,T),c!==null&&c.setSize(D,T);for(let y=0;y<I.length;y++){let S=I[y];S.setSize&&S.setSize(D,T)}},this.setEffects=function(D){I=D,M=I.length>0&&I[0].isRenderPass===!0;let T=o.width,y=o.height;I.length>0&&a===null&&(a=new ii(T,y,{type:Hi,depthBuffer:!1,stencilBuffer:!1}),c=new ii(T,y,{type:Hi,depthBuffer:!1,stencilBuffer:!1}));let S=r===!0&&I.some(k=>k.needsDepthTexture===!0);S!==(o.depthTexture!==null)&&(S===!0&&l===null&&(l=new Dr(T,y),s===!0&&(l.format=Ar,l.type=fo)),o.dispose(),o.depthTexture=S?l:null,o.resolveDepthBuffer=S,o.storeMultisampledDepthBuffer=S);for(let k=0;k<I.length;k++){let P=I[k];P.setSize&&P.setSize(T,y),S&&P.needsDepthTexture===!0&&P.setDepthTexture&&P.setDepthTexture(l)}},this.begin=function(D,T){if(p||D.toneMapping===rr&&I.length===0)return!1;if(x=T,T!==null){let y=T.width,S=T.height;(o.width!==y||o.height!==S)&&this.setSize(y,S)}return M===!1&&D.setRenderTarget(o),m=D.toneMapping,D.toneMapping=rr,!0},this.hasRenderPass=function(){return M},this.end=function(D,T){D.toneMapping=m,p=!0;let y=o,S=a;for(let k=0;k<I.length;k++){let P=I[k];P.enabled!==!1&&(P.render(D,S,y,T),P.needsSwap!==!1&&(y=S,S=S===a?c:a))}if(g!==D.outputColorSpace||E!==D.toneMapping){g=D.outputColorSpace,E=D.toneMapping,d.defines={},st.getTransfer(g)===_t&&(d.defines.SRGB_TRANSFER="");let k=G2[E];k&&(d.defines[k]=""),d.needsUpdate=!0}d.uniforms.tDiffuse.value=y.texture,D.setRenderTarget(x),D.render(f,h),x=null,p=!1},this.isCompositing=function(){return p},this.dispose=function(){o.dispose(),a!==null&&a.dispose(),c!==null&&c.dispose(),u.dispose(),d.dispose()}}var Xw=new an,Yw=new Dr(1,1),Zw=new wl(1),Kw=new ml,Jw=new lh,Qw=new Ml,Cw=[],Dw=[],Iw=new Float32Array(16),Aw=new Float32Array(9),Rw=new Float32Array(4);function Ja(n,e,t){let i=n[0];if(i<=0||i>0)return n;let r=e*t,s=Cw[r];if(s===void 0&&(s=new Float32Array(r),Cw[r]=s),e!==0){i.toArray(s,0);for(let o=1,a=0;o!==e;++o)a+=t,n[o].toArray(s,a)}return s}function Yt(n,e){if(n.length!==e.length)return!1;for(let t=0,i=n.length;t<i;t++)if(n[t]!==e[t])return!1;return!0}function Zt(n,e){for(let t=0,i=e.length;t<i;t++)n[t]=e[t]}function mp(n,e){let t=Dw[e];t===void 0&&(t=new Int32Array(e),Dw[e]=t);for(let i=0;i!==e;++i)t[i]=n.allocateTextureUnit();return t}function W2(n,e){let t=this.cache;t[0]!==e&&(n.uniform1f(this.addr,e),t[0]=e)}function $2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2f(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Yt(t,e))return;n.uniform2fv(this.addr,e),Zt(t,e)}}function q2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3f(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else if(e.r!==void 0)(t[0]!==e.r||t[1]!==e.g||t[2]!==e.b)&&(n.uniform3f(this.addr,e.r,e.g,e.b),t[0]=e.r,t[1]=e.g,t[2]=e.b);else{if(Yt(t,e))return;n.uniform3fv(this.addr,e),Zt(t,e)}}function X2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4f(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Yt(t,e))return;n.uniform4fv(this.addr,e),Zt(t,e)}}function Y2(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Yt(t,e))return;n.uniformMatrix2fv(this.addr,!1,e),Zt(t,e)}else{if(Yt(t,i))return;Rw.set(i),n.uniformMatrix2fv(this.addr,!1,Rw),Zt(t,i)}}function Z2(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Yt(t,e))return;n.uniformMatrix3fv(this.addr,!1,e),Zt(t,e)}else{if(Yt(t,i))return;Aw.set(i),n.uniformMatrix3fv(this.addr,!1,Aw),Zt(t,i)}}function K2(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Yt(t,e))return;n.uniformMatrix4fv(this.addr,!1,e),Zt(t,e)}else{if(Yt(t,i))return;Iw.set(i),n.uniformMatrix4fv(this.addr,!1,Iw),Zt(t,i)}}function J2(n,e){let t=this.cache;t[0]!==e&&(n.uniform1i(this.addr,e),t[0]=e)}function Q2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2i(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Yt(t,e))return;n.uniform2iv(this.addr,e),Zt(t,e)}}function ek(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3i(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(Yt(t,e))return;n.uniform3iv(this.addr,e),Zt(t,e)}}function tk(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4i(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Yt(t,e))return;n.uniform4iv(this.addr,e),Zt(t,e)}}function nk(n,e){let t=this.cache;t[0]!==e&&(n.uniform1ui(this.addr,e),t[0]=e)}function ik(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2ui(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Yt(t,e))return;n.uniform2uiv(this.addr,e),Zt(t,e)}}function rk(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3ui(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(Yt(t,e))return;n.uniform3uiv(this.addr,e),Zt(t,e)}}function sk(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4ui(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Yt(t,e))return;n.uniform4uiv(this.addr,e),Zt(t,e)}}function gp(n){return n.version===0&&(n.compareFunction=Kv,n.needsUpdate=!0),n}function ok(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r);let s;this.type===n.SAMPLER_2D_SHADOW?s=gp(Yw):s=Xw,t.setTexture2D(e||s,r)}function ak(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture3D(e||Jw,r)}function ck(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r);let s;this.type===n.SAMPLER_CUBE_SHADOW?s=gp(Zw):s=Qw,t.setTextureCube(e||s,r)}function lk(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture2DArray(e||Kw,r)}function uk(n){switch(n){case 5126:return W2;case 35664:return $2;case 35665:return q2;case 35666:return X2;case 35674:return Y2;case 35675:return Z2;case 35676:return K2;case 5124:case 35670:return J2;case 35667:case 35671:return Q2;case 35668:case 35672:return ek;case 35669:case 35673:return tk;case 5125:return nk;case 36294:return ik;case 36295:return rk;case 36296:return sk;case 35678:case 36198:case 36298:case 36306:case 35682:return ok;case 35679:case 36299:case 36307:return ak;case 35680:case 36300:case 36308:case 36293:return ck;case 36289:case 36303:case 36311:case 36292:return lk}}function dk(n,e){n.uniform1fv(this.addr,e)}function fk(n,e){let t=Ja(e,this.size,2);n.uniform2fv(this.addr,t)}function hk(n,e){let t=Ja(e,this.size,3);n.uniform3fv(this.addr,t)}function pk(n,e){let t=Ja(e,this.size,4);n.uniform4fv(this.addr,t)}function mk(n,e){let t=Ja(e,this.size,4);n.uniformMatrix2fv(this.addr,!1,t)}function gk(n,e){let t=Ja(e,this.size,9);n.uniformMatrix3fv(this.addr,!1,t)}function yk(n,e){let t=Ja(e,this.size,16);n.uniformMatrix4fv(this.addr,!1,t)}function vk(n,e){n.uniform1iv(this.addr,e)}function _k(n,e){n.uniform2iv(this.addr,e)}function Ek(n,e){n.uniform3iv(this.addr,e)}function xk(n,e){n.uniform4iv(this.addr,e)}function Sk(n,e){n.uniform1uiv(this.addr,e)}function Mk(n,e){n.uniform2uiv(this.addr,e)}function bk(n,e){n.uniform3uiv(this.addr,e)}function wk(n,e){n.uniform4uiv(this.addr,e)}function Tk(n,e,t){let i=this.cache,r=e.length,s=mp(t,r);Yt(i,s)||(n.uniform1iv(this.addr,s),Zt(i,s));let o;this.type===n.SAMPLER_2D_SHADOW?o=gp(Yw):o=Xw;for(let a=0;a!==r;++a)t.setTexture2D(e[a]||o,s[a])}function Ck(n,e,t){let i=this.cache,r=e.length,s=mp(t,r);Yt(i,s)||(n.uniform1iv(this.addr,s),Zt(i,s));for(let o=0;o!==r;++o)t.setTexture3D(e[o]||Jw,s[o])}function Dk(n,e,t){let i=this.cache,r=e.length,s=mp(t,r);Yt(i,s)||(n.uniform1iv(this.addr,s),Zt(i,s));let o;this.type===n.SAMPLER_CUBE_SHADOW?o=gp(Zw):o=Qw;for(let a=0;a!==r;++a)t.setTextureCube(e[a]||o,s[a])}function Ik(n,e,t){let i=this.cache,r=e.length,s=mp(t,r);Yt(i,s)||(n.uniform1iv(this.addr,s),Zt(i,s));for(let o=0;o!==r;++o)t.setTexture2DArray(e[o]||Kw,s[o])}function Ak(n){switch(n){case 5126:return dk;case 35664:return fk;case 35665:return hk;case 35666:return pk;case 35674:return mk;case 35675:return gk;case 35676:return yk;case 5124:case 35670:return vk;case 35667:case 35671:return _k;case 35668:case 35672:return Ek;case 35669:case 35673:return xk;case 5125:return Sk;case 36294:return Mk;case 36295:return bk;case 36296:return wk;case 35678:case 36198:case 36298:case 36306:case 35682:return Tk;case 35679:case 36299:case 36307:return Ck;case 35680:case 36300:case 36308:case 36293:return Dk;case 36289:case 36303:case 36311:case 36292:return Ik}}var u0=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.setValue=uk(t.type)}},d0=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.size=t.size,this.setValue=Ak(t.type)}},f0=class{constructor(e){this.id=e,this.seq=[],this.map={}}setValue(e,t,i){let r=this.seq;for(let s=0,o=r.length;s!==o;++s){let a=r[s];a.setValue(e,t[a.id],i)}}},c0=/(\w+)(\])?(\[|\.)?/g;function Nw(n,e){n.seq.push(e),n.map[e.id]=e}function Rk(n,e,t){let i=n.name,r=i.length;for(c0.lastIndex=0;;){let s=c0.exec(i),o=c0.lastIndex,a=s[1],c=s[2]==="]",l=s[3];if(c&&(a=a|0),l===void 0||l==="["&&o+2===r){Nw(t,l===void 0?new u0(a,n,e):new d0(a,n,e));break}else{let d=t.map[a];d===void 0&&(d=new f0(a),Nw(t,d)),t=d}}}var Za=class{constructor(e,t){this.seq=[],this.map={};let i=e.getProgramParameter(t,e.ACTIVE_UNIFORMS);for(let o=0;o<i;++o){let a=e.getActiveUniform(t,o),c=e.getUniformLocation(t,a.name);Rk(a,c,this)}let r=[],s=[];for(let o of this.seq)o.type===e.SAMPLER_2D_SHADOW||o.type===e.SAMPLER_CUBE_SHADOW||o.type===e.SAMPLER_2D_ARRAY_SHADOW?r.push(o):s.push(o);r.length>0&&(this.seq=r.concat(s))}setValue(e,t,i,r){let s=this.map[t];s!==void 0&&s.setValue(e,i,r)}setOptional(e,t,i){let r=t[i];r!==void 0&&this.setValue(e,i,r)}static upload(e,t,i,r){for(let s=0,o=t.length;s!==o;++s){let a=t[s],c=i[a.id];c.needsUpdate!==!1&&a.setValue(e,c.value,r)}}static seqWithValue(e,t){let i=[];for(let r=0,s=e.length;r!==s;++r){let o=e[r];o.id in t&&i.push(o)}return i}};function Pw(n,e,t){let i=n.createShader(e);return n.shaderSource(i,t),n.compileShader(i),i}var Nk=37297,Pk=0;function Ok(n,e){let t=n.split(`
`),i=[],r=Math.max(e-6,0),s=Math.min(e+6,t.length);for(let o=r;o<s;o++){let a=o+1;i.push(`${a===e?">":" "} ${a}: ${t[o]}`)}return i.join(`
`)}var Ow=new Ve;function Lk(n){st._getMatrix(Ow,st.workingColorSpace,n);let e=`mat3( ${Ow.elements.map(t=>t.toFixed(4))} )`;switch(st.getTransfer(n)){case pl:return[e,"LinearTransferOETF"];case _t:return[e,"sRGBTransferOETF"];default:return ke("WebGLProgram: Unsupported color space: ",n),[e,"LinearTransferOETF"]}}function Lw(n,e,t){let i=n.getShaderParameter(e,n.COMPILE_STATUS),s=(n.getShaderInfoLog(e)||"").trim();if(i&&s==="")return"";let o=/ERROR: 0:(\d+)/.exec(s);if(o){let a=parseInt(o[1]);return t.toUpperCase()+`

`+s+`

`+Ok(n.getShaderSource(e),a)}else return s}function Fk(n,e){let t=Lk(e);return[`vec4 ${n}( vec4 value ) {`,`	return ${t[1]}( vec4( ${t[0]} * value.rgb, value.a ) );`,"}"].join(`
`)}var kk={[Fv]:"Linear",[kv]:"Reinhard",[Uv]:"Cineon",[Ll]:"ACESFilmic",[Hv]:"AgX",[Vv]:"Neutral",[Bv]:"Custom"};function Uk(n,e){let t=kk[e];return t===void 0?(ke("WebGLProgram: Unsupported toneMapping:",e),"vec3 "+n+"( vec3 color ) { return LinearToneMapping( color ); }"):"vec3 "+n+"( vec3 color ) { return "+t+"ToneMapping( color ); }"}var hp=new F;function Bk(){st.getLuminanceCoefficients(hp);let n=hp.x.toFixed(4),e=hp.y.toFixed(4),t=hp.z.toFixed(4);return["float luminance( const in vec3 rgb ) {",`	const vec3 weights = vec3( ${n}, ${e}, ${t} );`,"	return dot( weights, rgb );","}"].join(`
`)}function Hk(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":"",n.extensionMultiDraw?"#extension GL_ANGLE_multi_draw : require":""].filter(Wl).join(`
`)}function Vk(n){let e=[];for(let t in n){let i=n[t];i!==!1&&e.push("#define "+t+" "+i)}return e.join(`
`)}function zk(n,e){let t={},i=n.getProgramParameter(e,n.ACTIVE_ATTRIBUTES);for(let r=0;r<i;r++){let s=n.getActiveAttrib(e,r),o=s.name,a=1;s.type===n.FLOAT_MAT2&&(a=2),s.type===n.FLOAT_MAT3&&(a=3),s.type===n.FLOAT_MAT4&&(a=4),t[o]={type:s.type,location:n.getAttribLocation(e,o),locationSize:a}}return t}function Wl(n){return n!==""}function Fw(n,e){let t=e.numSpotLightShadows+e.numSpotLightMaps-e.numSpotLightShadowsWithMaps;return n.replace(/NUM_SUN_LIGHTS/g,e.numSunLights).replace(/NUM_DIR_LIGHTS/g,e.numDirLights).replace(/NUM_SPOT_LIGHTS/g,e.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,e.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,t).replace(/NUM_RECT_AREA_LIGHTS/g,e.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,e.numPointLights).replace(/NUM_HEMI_LIGHTS/g,e.numHemiLights).replace(/NUM_SUN_LIGHT_SHADOWS/g,e.numSunLightShadows).replace(/NUM_DIR_LIGHT_SHADOWS/g,e.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,e.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,e.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,e.numPointLightShadows).replace(/NUM_LIGHT_PROBE_GRIDS/g,e.numLightProbeGrids)}function kw(n,e){return n.replace(/NUM_CLIPPING_PLANES/g,e.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,e.numClippingPlanes-e.numClipIntersection)}var Gk=/^[ \t]*#include +<([\w\d./]+)>/gm;function h0(n){return n.replace(Gk,jk)}function jk(n,e){let t=Je[e];if(t===void 0)throw new Error("THREE.WebGLProgram: Can not resolve #include <"+e+">");return h0(t)}var Wk=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function Uw(n){return n.replace(Wk,$k)}function $k(n,e,t,i){let r="";for(let s=parseInt(e);s<parseInt(t);s++)r+=i.replace(/\[\s*i\s*\]/g,"[ "+s+" ]").replace(/UNROLLED_LOOP_INDEX/g,s);return r}function Bw(n){let e=`precision ${n.precision} float;
	precision ${n.precision} int;
	precision ${n.precision} sampler2D;
	precision ${n.precision} samplerCube;
	precision ${n.precision} sampler3D;
	precision ${n.precision} sampler2DArray;
	precision ${n.precision} sampler2DShadow;
	precision ${n.precision} samplerCubeShadow;
	precision ${n.precision} sampler2DArrayShadow;
	precision ${n.precision} isampler2D;
	precision ${n.precision} isampler3D;
	precision ${n.precision} isamplerCube;
	precision ${n.precision} isampler2DArray;
	precision ${n.precision} usampler2D;
	precision ${n.precision} usampler3D;
	precision ${n.precision} usamplerCube;
	precision ${n.precision} usampler2DArray;
	`;return n.precision==="highp"?e+=`
#define HIGH_PRECISION`:n.precision==="mediump"?e+=`
#define MEDIUM_PRECISION`:n.precision==="lowp"&&(e+=`
#define LOW_PRECISION`),e}var qk={[ao]:"SHADOWMAP_TYPE_PCF",[Wa]:"SHADOWMAP_TYPE_VSM"};function Xk(n){return qk[n.shadowMapType]||"SHADOWMAP_TYPE_BASIC"}var Yk={[qa]:"ENVMAP_MODE_REFRACTION"};function Zk(n){return n.envMap===!1?"ENVMAP_MODE_REFLECTION":Yk[n.envMapMode]||"ENVMAP_MODE_REFLECTION"}var Kk={[wh]:"ENVMAP_BLENDING_MULTIPLY",[tw]:"ENVMAP_BLENDING_MIX",[nw]:"ENVMAP_BLENDING_ADD"};function Jk(n){return n.envMap===!1?"ENVMAP_BLENDING_NONE":Kk[n.combine]||"ENVMAP_BLENDING_NONE"}function Qk(n,e,t,i){let r=n.getContext(),s=t.defines,o=t.vertexShader,a=t.fragmentShader,c=Xk(t),l=t.envMapPMREM===!0?"ENVMAP_TYPE_PMREM":"ENVMAP_TYPE_CUBE",u=Zk(t),d=Jk(t),f=Hk(t),h=Vk(s),g=r.createProgram(),E,p,m=t.glslVersion?"#version "+t.glslVersion+`
`:"";t.isRawShaderMaterial?(E=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h].filter(Wl).join(`
`),E.length>0&&(E+=`
`),p=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h].filter(Wl).join(`
`),p.length>0&&(p+=`
`)):(E=[Bw(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h,t.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",t.batching?"#define USE_BATCHING":"",t.batchingColor?"#define USE_BATCHING_COLOR":"",t.instancing?"#define USE_INSTANCING":"",t.instancingColor?"#define USE_INSTANCING_COLOR":"",t.instancingMorph?"#define USE_INSTANCING_MORPH":"",t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.map?"#define USE_MAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+u:"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.displacementMap?"#define USE_DISPLACEMENTMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.mapUv?"#define MAP_UV "+t.mapUv:"",t.alphaMapUv?"#define ALPHAMAP_UV "+t.alphaMapUv:"",t.lightMapUv?"#define LIGHTMAP_UV "+t.lightMapUv:"",t.aoMapUv?"#define AOMAP_UV "+t.aoMapUv:"",t.emissiveMapUv?"#define EMISSIVEMAP_UV "+t.emissiveMapUv:"",t.bumpMapUv?"#define BUMPMAP_UV "+t.bumpMapUv:"",t.normalMapUv?"#define NORMALMAP_UV "+t.normalMapUv:"",t.displacementMapUv?"#define DISPLACEMENTMAP_UV "+t.displacementMapUv:"",t.metalnessMapUv?"#define METALNESSMAP_UV "+t.metalnessMapUv:"",t.roughnessMapUv?"#define ROUGHNESSMAP_UV "+t.roughnessMapUv:"",t.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+t.anisotropyMapUv:"",t.clearcoatMapUv?"#define CLEARCOATMAP_UV "+t.clearcoatMapUv:"",t.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+t.clearcoatNormalMapUv:"",t.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+t.clearcoatRoughnessMapUv:"",t.diffuseRoughnessMapUv?"#define DIFFUSE_ROUGHNESSMAP_UV "+t.diffuseRoughnessMapUv:"",t.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+t.iridescenceMapUv:"",t.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+t.iridescenceThicknessMapUv:"",t.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+t.sheenColorMapUv:"",t.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+t.sheenRoughnessMapUv:"",t.specularMapUv?"#define SPECULARMAP_UV "+t.specularMapUv:"",t.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+t.specularColorMapUv:"",t.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+t.specularIntensityMapUv:"",t.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+t.transmissionMapUv:"",t.thicknessMapUv?"#define THICKNESSMAP_UV "+t.thicknessMapUv:"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexNormals?"#define HAS_NORMAL":"",t.vertexColors?"#define USE_COLOR":"",t.vertexAlphas?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.flatShading?"#define FLAT_SHADED":"",t.skinning?"#define USE_SKINNING":"",t.morphTargets?"#define USE_MORPHTARGETS":"",t.morphNormals&&t.flatShading===!1?"#define USE_MORPHNORMALS":"",t.morphColors?"#define USE_MORPHCOLORS":"",t.morphTargetsCount>0?"#define MORPHTARGETS_TEXTURE_STRIDE "+t.morphTextureStride:"",t.morphTargetsCount>0?"#define MORPHTARGETS_COUNT "+t.morphTargetsCount:"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.sizeAttenuation?"#define USE_SIZEATTENUATION":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",t.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","#ifdef USE_INSTANCING_MORPH","	uniform sampler2D morphTexture;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(Wl).join(`
`),p=[Bw(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h,t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.alphaToCoverage?"#define ALPHA_TO_COVERAGE":"",t.map?"#define USE_MAP":"",t.matcap?"#define USE_MATCAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+l:"",t.envMap?"#define "+u:"",t.envMap?"#define "+d:"",t.envMapPMREM?"#define ENVMAP_MAX_LOD "+t.envMapMaxLod+".0":"",t.envMapPMREM?"#define ENVMAP_SIZE "+t.envMapSize+".0":"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.packedNormalMap?"#define USE_PACKED_NORMALMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoat?"#define USE_CLEARCOAT":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.diffuseRoughness?"#define USE_DIFFUSE_ROUGHNESS":"",t.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",t.dispersion?"#define USE_DISPERSION":"",t.retroreflection?"#define USE_RETROREFLECTION":"",t.iridescence?"#define USE_IRIDESCENCE":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaTest?"#define USE_ALPHATEST":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.sheen?"#define USE_SHEEN":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexColors||t.instancingColor?"#define USE_COLOR":"",t.vertexAlphas||t.batchingColor?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.gradientMap?"#define USE_GRADIENTMAP":"",t.flatShading?"#define FLAT_SHADED":"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",t.decodeVideoTextureEmissive?"#define DECODE_VIDEO_TEXTURE_EMISSIVE":"",t.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",t.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",t.toneMapping!==rr?"#define TONE_MAPPING":"",t.toneMapping!==rr?Je.tonemapping_pars_fragment:"",t.toneMapping!==rr?Uk("toneMapping",t.toneMapping):"",t.dithering?"#define DITHERING":"",t.opaque?"#define OPAQUE":"",Je.colorspace_pars_fragment,Fk("linearToOutputTexel",t.outputColorSpace),Bk(),t.useDepthPacking?"#define DEPTH_PACKING "+t.depthPacking:"",`
`].filter(Wl).join(`
`)),o=h0(o),o=Fw(o,t),o=kw(o,t),a=h0(a),a=Fw(a,t),a=kw(a,t),o=Uw(o),a=Uw(a),t.isRawShaderMaterial!==!0&&(m=`#version 300 es
`,E=[f,"#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+E,p=["#define varying in",t.glslVersion===Jv?"":"layout(location = 0) out highp vec4 pc_fragColor;",t.glslVersion===Jv?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+p);let x=m+E+o,I=m+p+a,M=Pw(r,r.VERTEX_SHADER,x),D=Pw(r,r.FRAGMENT_SHADER,I);r.attachShader(g,M),r.attachShader(g,D),t.index0AttributeName!==void 0?r.bindAttribLocation(g,0,t.index0AttributeName):t.hasPositionAttribute===!0&&r.bindAttribLocation(g,0,"position"),r.linkProgram(g);function T(P){if(n.debug.checkShaderErrors){let L=r.getProgramInfoLog(g)||"",U=r.getShaderInfoLog(M)||"",$=r.getShaderInfoLog(D)||"",N=L.trim(),j=U.trim(),Z=$.trim(),G=!0,se=!0;if(r.getProgramParameter(g,r.LINK_STATUS)===!1)if(G=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(r,g,M,D);else{let q=Lw(r,M,"vertex"),C=Lw(r,D,"fragment");He("WebGLProgram: Shader Error "+r.getError()+" - VALIDATE_STATUS "+r.getProgramParameter(g,r.VALIDATE_STATUS)+`

Material Name: `+P.name+`
Material Type: `+P.type+`

Program Info Log: `+N+`
`+q+`
`+C)}else N!==""?ke("WebGLProgram: Program Info Log:",N):(j===""||Z==="")&&(se=!1);se&&(P.diagnostics={runnable:G,programLog:N,vertexShader:{log:j,prefix:E},fragmentShader:{log:Z,prefix:p}})}r.deleteShader(M),r.deleteShader(D),y=new Za(r,g),S=zk(r,g)}let y;this.getUniforms=function(){return y===void 0&&T(this),y};let S;this.getAttributes=function(){return S===void 0&&T(this),S};let k=t.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return k===!1&&(k=r.getProgramParameter(g,Nk)),k},this.destroy=function(){i.releaseStatesOfProgram(this),r.deleteProgram(g),this.program=void 0},this.type=t.shaderType,this.name=t.shaderName,this.id=Pk++,this.cacheKey=e,this.usedTimes=1,this.program=g,this.vertexShader=M,this.fragmentShader=D,this}var eU=0,p0=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(e,t,i){let r=this._getShaderCacheForMaterial(e);return r.has(t)===!1&&(r.add(t),t.usedTimes++),r.has(i)===!1&&(r.add(i),i.usedTimes++),this}remove(e){let t=this.materialCache.get(e);for(let i of t)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(e),this}getVertexShaderStage(e){return this._getShaderStage(e.vertexShader)}getFragmentShaderStage(e){return this._getShaderStage(e.fragmentShader)}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(e){let t=this.materialCache,i=t.get(e);return i===void 0&&(i=new Set,t.set(e,i)),i}_getShaderStage(e){let t=this.shaderCache,i=t.get(e);return i===void 0&&(i=new m0(e),t.set(e,i)),i}},m0=class{constructor(e){this.id=eU++,this.code=e,this.usedTimes=0}};function tU(n){return n===us||n===Vl||n===zl}function nU(n,e,t,i,r,s){let o=new gl,a=new p0,c=new Set,l=[],u=new Map,d=i.logarithmicDepthBuffer,f={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distance",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function h(y){return c.add(y),y===0?"uv":`uv${y}`}function g(y,S,k,P,L,U){let $=P.fog,N=L.geometry,j=y.isMeshStandardMaterial||y.isMeshLambertMaterial||y.isMeshPhongMaterial?P.environment:null,Z=y.isMeshStandardMaterial||y.isMeshLambertMaterial&&!y.envMap||y.isMeshPhongMaterial&&!y.envMap,G=e.get(y.envMap||j,Z),se=f[y.type],q=i.precision;y.precision!==null&&(q=i.getMaxPrecision(y.precision),q!==y.precision&&ke("WebGLProgram.getParameters:",y.precision,"not supported, using",q,"instead."));let C=N.morphAttributes.position||N.morphAttributes.normal||N.morphAttributes.color,w=C!==void 0?C.length:0,ee=0;N.morphAttributes.position!==void 0&&(ee=1),N.morphAttributes.normal!==void 0&&(ee=2),N.morphAttributes.color!==void 0&&(ee=3);let le,H,te,ie;if(se){let xe=or[se];le=xe.vertexShader,H=xe.fragmentShader}else{le=y.vertexShader,H=y.fragmentShader;let xe=a.getVertexShaderStage(y),xt=a.getFragmentShaderStage(y);a.update(y,xe,xt),te=xe.id,ie=xt.id}let re=n.getRenderTarget(),ne=n.state.buffers.depth.getReversed(),be=L.isInstancedMesh===!0,$e=L.isBatchedMesh===!0,Ee=!!y.map,Oe=!!y.matcap,ze=!!G,we=ze&&G.isPMREMTexture===!0,ft=!!y.aoMap,ht=!!y.lightMap,Dt=!!y.bumpMap&&y.wireframe===!1,ut=!!y.normalMap,Kt=!!y.displacementMap,Et=!!y.emissiveMap,Fn=!!y.metalnessMap,kn=!!y.roughnessMap,Un=y.anisotropy>0,O=y.clearcoat>0,Bn=y.diffuseRoughness>0,Tt=y.dispersion>0,It=y.retroreflectivity>0,_e=y.iridescence>0,Ut=y.sheen>0,Ne=y.transmission>0,Ue=Un&&!!y.anisotropyMap,b=O&&!!y.clearcoatMap,v=O&&!!y.clearcoatNormalMap,V=O&&!!y.clearcoatRoughnessMap,oe=Bn&&!!y.diffuseRoughnessMap,Q=_e&&!!y.iridescenceMap,de=_e&&!!y.iridescenceThicknessMap,ye=Ut&&!!y.sheenColorMap,Y=Ut&&!!y.sheenRoughnessMap,K=!!y.specularMap,pe=!!y.specularColorMap,A=!!y.specularIntensityMap,J=Ne&&!!y.transmissionMap,X=Ne&&!!y.thicknessMap,me=!!y.gradientMap,ue=!!y.alphaMap,fe=y.alphaTest>0,Re=!!y.alphaHash,Ke=!!y.extensions,ce=rr;y.toneMapped&&(re===null||re.isXRRenderTarget===!0)&&(ce=n.toneMapping);let Pe=we?G.isCompressedCubeTexture?G.image[0].mipmaps:G.mipmaps:null,Ye={shaderID:se,shaderType:y.type,shaderName:y.name,vertexShader:le,fragmentShader:H,defines:y.defines,customVertexShaderID:te,customFragmentShaderID:ie,isRawShaderMaterial:y.isRawShaderMaterial===!0,glslVersion:y.glslVersion,precision:q,batching:$e,batchingColor:$e&&L._colorsTexture!==null,instancing:be,instancingColor:be&&L.instanceColor!==null,instancingMorph:be&&L.morphTexture!==null,outputColorSpace:re===null?n.outputColorSpace:re.isXRRenderTarget===!0?re.texture.colorSpace:st.workingColorSpace,alphaToCoverage:!!y.alphaToCoverage,map:Ee,matcap:Oe,envMap:ze,envMapMode:ze&&G.mapping,envMapPMREM:we,envMapMaxLod:we?Pe.length-1:null,envMapSize:we?Pe[0].width:null,aoMap:ft,lightMap:ht,bumpMap:Dt,normalMap:ut,displacementMap:Kt,emissiveMap:Et,normalMapObjectSpace:ut&&y.normalMapType===sw,normalMapTangentSpace:ut&&y.normalMapType===Gl,packedNormalMap:ut&&y.normalMapType===Gl&&tU(y.normalMap.format),metalnessMap:Fn,roughnessMap:kn,anisotropy:Un,anisotropyMap:Ue,clearcoat:O,clearcoatMap:b,clearcoatNormalMap:v,clearcoatRoughnessMap:V,diffuseRoughness:Bn,diffuseRoughnessMap:oe,dispersion:Tt,retroreflection:It,iridescence:_e,iridescenceMap:Q,iridescenceThicknessMap:de,sheen:Ut,sheenColorMap:ye,sheenRoughnessMap:Y,specularMap:K,specularColorMap:pe,specularIntensityMap:A,transmission:Ne,transmissionMap:J,thicknessMap:X,gradientMap:me,opaque:y.transparent===!1&&y.blending===$a&&y.alphaToCoverage===!1,alphaMap:ue,alphaTest:fe,alphaHash:Re,combine:y.combine,mapUv:Ee&&h(y.map.channel),aoMapUv:ft&&h(y.aoMap.channel),lightMapUv:ht&&h(y.lightMap.channel),bumpMapUv:Dt&&h(y.bumpMap.channel),normalMapUv:ut&&h(y.normalMap.channel),displacementMapUv:Kt&&h(y.displacementMap.channel),emissiveMapUv:Et&&h(y.emissiveMap.channel),metalnessMapUv:Fn&&h(y.metalnessMap.channel),roughnessMapUv:kn&&h(y.roughnessMap.channel),anisotropyMapUv:Ue&&h(y.anisotropyMap.channel),clearcoatMapUv:b&&h(y.clearcoatMap.channel),clearcoatNormalMapUv:v&&h(y.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:V&&h(y.clearcoatRoughnessMap.channel),diffuseRoughnessMapUv:oe&&h(y.diffuseRoughnessMap.channel),iridescenceMapUv:Q&&h(y.iridescenceMap.channel),iridescenceThicknessMapUv:de&&h(y.iridescenceThicknessMap.channel),sheenColorMapUv:ye&&h(y.sheenColorMap.channel),sheenRoughnessMapUv:Y&&h(y.sheenRoughnessMap.channel),specularMapUv:K&&h(y.specularMap.channel),specularColorMapUv:pe&&h(y.specularColorMap.channel),specularIntensityMapUv:A&&h(y.specularIntensityMap.channel),transmissionMapUv:J&&h(y.transmissionMap.channel),thicknessMapUv:X&&h(y.thicknessMap.channel),alphaMapUv:ue&&h(y.alphaMap.channel),vertexTangents:!!N.attributes.tangent&&(ut||Un),vertexNormals:!!N.attributes.normal,vertexColors:y.vertexColors,vertexAlphas:y.vertexColors===!0&&!!N.attributes.color&&N.attributes.color.itemSize===4,pointsUvs:L.isPoints===!0&&!!N.attributes.uv&&(Ee||ue),fog:!!$,useFog:y.fog===!0,fogExp2:!!$&&$.isFogExp2,flatShading:y.wireframe===!1&&(y.flatShading===!0||N.attributes.normal===void 0&&ut===!1&&(y.isMeshLambertMaterial||y.isMeshPhongMaterial||y.isMeshStandardMaterial||y.isMeshPhysicalMaterial)),sizeAttenuation:y.sizeAttenuation===!0,logarithmicDepthBuffer:d,reversedDepthBuffer:ne,skinning:L.isSkinnedMesh===!0,hasPositionAttribute:N.attributes.position!==void 0,morphTargets:N.morphAttributes.position!==void 0,morphNormals:N.morphAttributes.normal!==void 0,morphColors:N.morphAttributes.color!==void 0,morphTargetsCount:w,morphTextureStride:ee,numSunLights:S.sun.length,numDirLights:S.directional.length,numPointLights:S.point.length,numSpotLights:S.spot.length,numSpotLightMaps:S.spotLightMap.length,numRectAreaLights:S.rectArea.length,numHemiLights:S.hemi.length,numSunLightShadows:S.sunShadowMap.length,numDirLightShadows:S.directionalShadowMap.length,numPointLightShadows:S.pointShadowMap.length,numSpotLightShadows:S.spotShadowMap.length,numSpotLightShadowsWithMaps:S.numSpotLightShadowsWithMaps,numLightProbes:S.numLightProbes,numLightProbeGrids:U.filter(xe=>xe.texture!==null).length,numClippingPlanes:s.numPlanes,numClipIntersection:s.numIntersection,dithering:y.dithering,shadowMapEnabled:n.shadowMap.enabled&&k.length>0,shadowMapType:n.shadowMap.type,toneMapping:ce,decodeVideoTexture:Ee&&y.map.isVideoTexture===!0&&st.getTransfer(y.map.colorSpace)===_t,decodeVideoTextureEmissive:Et&&y.emissiveMap.isVideoTexture===!0&&st.getTransfer(y.emissiveMap.colorSpace)===_t,premultipliedAlpha:y.premultipliedAlpha,doubleSided:y.side===ai,flipSided:y.side===gn,useDepthPacking:y.depthPacking>=0,depthPacking:y.depthPacking||0,index0AttributeName:y.index0AttributeName,extensionClipCullDistance:Ke&&y.extensions.clipCullDistance===!0&&t.has("WEBGL_clip_cull_distance"),extensionMultiDraw:(Ke&&y.extensions.multiDraw===!0||$e)&&t.has("WEBGL_multi_draw"),rendererExtensionParallelShaderCompile:t.has("KHR_parallel_shader_compile"),customProgramCacheKey:y.customProgramCacheKey()};return Ye.vertexUv1s=c.has(1),Ye.vertexUv2s=c.has(2),Ye.vertexUv3s=c.has(3),c.clear(),Ye}function E(y){let S=[];if(y.shaderID?S.push(y.shaderID):(S.push(y.customVertexShaderID),S.push(y.customFragmentShaderID)),y.defines!==void 0)for(let k in y.defines)S.push(k),S.push(y.defines[k]);return y.isRawShaderMaterial===!1&&(p(S,y),m(S,y),S.push(n.outputColorSpace)),S.push(y.customProgramCacheKey),S.join()}function p(y,S){y.push(S.precision),y.push(S.outputColorSpace),y.push(S.envMapMode),y.push(S.envMapPMREM),y.push(S.envMapMaxLod),y.push(S.envMapSize),y.push(S.mapUv),y.push(S.alphaMapUv),y.push(S.lightMapUv),y.push(S.aoMapUv),y.push(S.bumpMapUv),y.push(S.normalMapUv),y.push(S.displacementMapUv),y.push(S.emissiveMapUv),y.push(S.metalnessMapUv),y.push(S.roughnessMapUv),y.push(S.anisotropyMapUv),y.push(S.clearcoatMapUv),y.push(S.clearcoatNormalMapUv),y.push(S.clearcoatRoughnessMapUv),y.push(S.diffuseRoughnessMapUv),y.push(S.iridescenceMapUv),y.push(S.iridescenceThicknessMapUv),y.push(S.sheenColorMapUv),y.push(S.sheenRoughnessMapUv),y.push(S.specularMapUv),y.push(S.specularColorMapUv),y.push(S.specularIntensityMapUv),y.push(S.transmissionMapUv),y.push(S.thicknessMapUv),y.push(S.combine),y.push(S.fogExp2),y.push(S.sizeAttenuation),y.push(S.morphTargetsCount),y.push(S.numSunLights),y.push(S.numDirLights),y.push(S.numPointLights),y.push(S.numSpotLights),y.push(S.numSpotLightMaps),y.push(S.numHemiLights),y.push(S.numRectAreaLights),y.push(S.numSunLightShadows),y.push(S.numDirLightShadows),y.push(S.numPointLightShadows),y.push(S.numSpotLightShadows),y.push(S.numSpotLightShadowsWithMaps),y.push(S.numLightProbes),y.push(S.numLightProbeGrids),y.push(S.shadowMapType),y.push(S.toneMapping),y.push(S.numClippingPlanes),y.push(S.numClipIntersection),y.push(S.depthPacking)}function m(y,S){o.disableAll(),S.instancing&&o.enable(0),S.instancingColor&&o.enable(1),S.instancingMorph&&o.enable(2),S.matcap&&o.enable(3),S.envMap&&o.enable(4),S.normalMapObjectSpace&&o.enable(5),S.normalMapTangentSpace&&o.enable(6),S.clearcoat&&o.enable(7),S.iridescence&&o.enable(8),S.alphaTest&&o.enable(9),S.vertexColors&&o.enable(10),S.vertexAlphas&&o.enable(11),S.vertexUv1s&&o.enable(12),S.vertexUv2s&&o.enable(13),S.vertexUv3s&&o.enable(14),S.vertexTangents&&o.enable(15),S.anisotropy&&o.enable(16),S.alphaHash&&o.enable(17),S.batching&&o.enable(18),S.dispersion&&o.enable(19),S.retroreflection&&o.enable(24),S.diffuseRoughness&&o.enable(25),S.batchingColor&&o.enable(20),S.gradientMap&&o.enable(21),S.packedNormalMap&&o.enable(22),S.vertexNormals&&o.enable(23),y.push(o.mask),o.disableAll(),S.fog&&o.enable(0),S.useFog&&o.enable(1),S.flatShading&&o.enable(2),S.logarithmicDepthBuffer&&o.enable(3),S.reversedDepthBuffer&&o.enable(4),S.skinning&&o.enable(5),S.morphTargets&&o.enable(6),S.morphNormals&&o.enable(7),S.morphColors&&o.enable(8),S.premultipliedAlpha&&o.enable(9),S.shadowMapEnabled&&o.enable(10),S.doubleSided&&o.enable(11),S.flipSided&&o.enable(12),S.useDepthPacking&&o.enable(13),S.dithering&&o.enable(14),S.transmission&&o.enable(15),S.sheen&&o.enable(16),S.opaque&&o.enable(17),S.pointsUvs&&o.enable(18),S.decodeVideoTexture&&o.enable(19),S.decodeVideoTextureEmissive&&o.enable(20),S.alphaToCoverage&&o.enable(21),S.numLightProbeGrids>0&&o.enable(22),S.hasPositionAttribute&&o.enable(23),y.push(o.mask)}function x(y){let S=f[y.type],k;if(S){let P=or[S];k=Ew.clone(P.uniforms)}else k=y.uniforms;return k}function I(y,S){let k=u.get(S);return k!==void 0?++k.usedTimes:(k=new Qk(n,S,y,r),l.push(k),u.set(S,k)),k}function M(y){if(--y.usedTimes===0){let S=l.indexOf(y);l[S]=l[l.length-1],l.pop(),u.delete(y.cacheKey),y.destroy()}}function D(y){a.remove(y)}function T(){a.dispose()}return{getParameters:g,getProgramCacheKey:E,getUniforms:x,acquireProgram:I,releaseProgram:M,releaseShaderCache:D,programs:l,dispose:T}}function iU(){let n=new WeakMap;function e(o){return n.has(o)}function t(o){let a=n.get(o);return a===void 0&&(a={},n.set(o,a)),a}function i(o){n.delete(o)}function r(o,a,c){n.get(o)[a]=c}function s(){n=new WeakMap}return{has:e,get:t,remove:i,update:r,dispose:s}}function rU(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.material.id!==e.material.id?n.material.id-e.material.id:n.materialVariant!==e.materialVariant?n.materialVariant-e.materialVariant:n.z!==e.z?n.z-e.z:n.id-e.id}function Hw(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.z!==e.z?e.z-n.z:n.id-e.id}function Vw(){let n=[],e=0,t=[],i=[],r=[];function s(){e=0,t.length=0,i.length=0,r.length=0}function o(f){let h=0;return f.isInstancedMesh&&(h+=2),f.isSkinnedMesh&&(h+=1),h}function a(f,h,g,E,p,m){let x=n[e];return x===void 0?(x={id:f.id,object:f,geometry:h,material:g,materialVariant:o(f),groupOrder:E,renderOrder:f.renderOrder,z:p,group:m},n[e]=x):(x.id=f.id,x.object=f,x.geometry=h,x.material=g,x.materialVariant=o(f),x.groupOrder=E,x.renderOrder=f.renderOrder,x.z=p,x.group=m),e++,x}function c(f,h,g,E,p,m,x){x.reversedDepth===!0&&(p=-p);let I=a(f,h,g,E,p,m);g.transmission>0?i.push(I):g.transparent===!0?r.push(I):t.push(I)}function l(f,h,g,E,p,m){let x=a(f,h,g,E,p,m);g.transmission>0?i.unshift(x):g.transparent===!0?r.unshift(x):t.unshift(x)}function u(f,h){t.length>1&&t.sort(f||rU),i.length>1&&i.sort(h||Hw),r.length>1&&r.sort(h||Hw)}function d(){for(let f=e,h=n.length;f<h;f++){let g=n[f];if(g.id===null)break;g.id=null,g.object=null,g.geometry=null,g.material=null,g.group=null}}return{opaque:t,transmissive:i,transparent:r,init:s,push:c,unshift:l,finish:d,sort:u}}function sU(){let n=new WeakMap;function e(i,r){let s=n.get(i),o;return s===void 0?(o=new Vw,n.set(i,[o])):r>=s.length?(o=new Vw,s.push(o)):o=s[r],o}function t(){n=new WeakMap}return{get:e,dispose:t}}function oU(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"SunLight":case"DirectionalLight":t={direction:new F,color:new Xe};break;case"SpotLight":t={position:new F,direction:new F,color:new Xe,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":t={position:new F,color:new Xe,distance:0,decay:0};break;case"HemisphereLight":t={direction:new F,skyColor:new Xe,groundColor:new Xe};break;case"RectAreaLight":t={color:new Xe,position:new F,halfWidth:new F,halfHeight:new F};break}return n[e.id]=t,t}}}function aU(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"SunLight":case"DirectionalLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new tt};break;case"SpotLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new tt};break;case"PointLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new tt,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[e.id]=t,t}}}var cU=0;function lU(n,e){return(e.castShadow?2:0)-(n.castShadow?2:0)+(e.map?1:0)-(n.map?1:0)}function uU(n){let e=new oU,t=aU(),i={version:0,hash:{sunLength:-1,directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numSunShadows:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],sun:[],sunShadow:[],sunShadowMap:[],sunShadowMatrix:[],sunShadowCascade:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let l=0;l<9;l++)i.probe.push(new F);let r=new F,s=new wt,o=new wt;function a(l){let u=0,d=0,f=0;for(let U=0;U<9;U++)i.probe[U].set(0,0,0);let h=0,g=0,E=0,p=0,m=0,x=0,I=0,M=0,D=0,T=0,y=0,S=0,k=0,P=0;l.sort(lU);for(let U=0,$=l.length;U<$;U++){let N=l[U],j=N.color,Z=N.intensity,G=N.distance,se=null;if(N.shadow&&N.shadow.map&&(N.shadow.map.texture.format===us?se=N.shadow.map.texture:se=N.shadow.map.depthTexture||N.shadow.map.texture),N.isAmbientLight)u+=j.r*Z,d+=j.g*Z,f+=j.b*Z;else if(N.isLightProbe){for(let q=0;q<9;q++)i.probe[q].addScaledVector(N.sh.coefficients[q],Z);P++}else if(N.isSunLight){let q=e.get(N);if(q.color.copy(N.color).multiplyScalar(N.intensity),N.castShadow){let C=N.shadow,w=t.get(N);w.shadowIntensity=C.intensity,w.shadowBias=C.bias,w.shadowNormalBias=C.normalBias,w.shadowRadius=C.radius,w.shadowMapSize.copy(C.mapSize).multiply(C.getFrameExtents()),i.sunShadow[g]=w,i.sunShadowMap[g]=se;let ee=C.getViewportCount();for(let le=0;le<ee;le++)i.sunShadowMatrix[E+le]=C.getMatrix(le),i.sunShadowCascade[E+le]=C._cascadeData[le];E+=ee,g++}i.sun[h]=q,h++}else if(N.isDirectionalLight){let q=e.get(N);if(q.color.copy(N.color).multiplyScalar(N.intensity),N.castShadow){let C=N.shadow,w=t.get(N);w.shadowIntensity=C.intensity,w.shadowBias=C.bias,w.shadowNormalBias=C.normalBias,w.shadowRadius=C.radius,w.shadowMapSize=C.mapSize,i.directionalShadow[p]=w,i.directionalShadowMap[p]=se,i.directionalShadowMatrix[p]=N.shadow.matrix,D++}i.directional[p]=q,p++}else if(N.isSpotLight){let q=e.get(N);q.position.setFromMatrixPosition(N.matrixWorld),q.color.copy(j).multiplyScalar(Z),q.distance=G,q.coneCos=Math.cos(N.angle),q.penumbraCos=Math.cos(N.angle*(1-N.penumbra)),q.decay=N.decay,i.spot[x]=q;let C=N.shadow;if(N.map&&(i.spotLightMap[S]=N.map,S++,C.updateMatrices(N),N.castShadow&&k++),i.spotLightMatrix[x]=C.matrix,N.castShadow){let w=t.get(N);w.shadowIntensity=C.intensity,w.shadowBias=C.bias,w.shadowNormalBias=C.normalBias,w.shadowRadius=C.radius,w.shadowMapSize=C.mapSize,i.spotShadow[x]=w,i.spotShadowMap[x]=se,y++}x++}else if(N.isRectAreaLight){let q=e.get(N);q.color.copy(j).multiplyScalar(Z),q.halfWidth.set(N.width*.5,0,0),q.halfHeight.set(0,N.height*.5,0),i.rectArea[I]=q,I++}else if(N.isPointLight){let q=e.get(N);if(q.color.copy(N.color).multiplyScalar(N.intensity),q.distance=N.distance,q.decay=N.decay,N.castShadow){let C=N.shadow,w=t.get(N);w.shadowIntensity=C.intensity,w.shadowBias=C.bias,w.shadowNormalBias=C.normalBias,w.shadowRadius=C.radius,w.shadowMapSize=C.mapSize,w.shadowCameraNear=C.camera.near,w.shadowCameraFar=C.camera.far,i.pointShadow[m]=w,i.pointShadowMap[m]=se,i.pointShadowMatrix[m]=N.shadow.matrix,T++}i.point[m]=q,m++}else if(N.isHemisphereLight){let q=e.get(N);q.skyColor.copy(N.color).multiplyScalar(Z),q.groundColor.copy(N.groundColor).multiplyScalar(Z),i.hemi[M]=q,M++}}I>0&&(n.has("OES_texture_float_linear")===!0?(i.rectAreaLTC1=Se.LTC_FLOAT_1,i.rectAreaLTC2=Se.LTC_FLOAT_2):(i.rectAreaLTC1=Se.LTC_HALF_1,i.rectAreaLTC2=Se.LTC_HALF_2)),i.ambient[0]=u,i.ambient[1]=d,i.ambient[2]=f;let L=i.hash;(L.sunLength!==h||L.directionalLength!==p||L.pointLength!==m||L.spotLength!==x||L.rectAreaLength!==I||L.hemiLength!==M||L.numSunShadows!==g||L.numDirectionalShadows!==D||L.numPointShadows!==T||L.numSpotShadows!==y||L.numSpotMaps!==S||L.numLightProbes!==P)&&(i.sun.length=h,i.directional.length=p,i.spot.length=x,i.rectArea.length=I,i.point.length=m,i.hemi.length=M,i.sunShadow.length=g,i.sunShadowMap.length=g,i.sunShadowMatrix.length=E,i.sunShadowCascade.length=E,i.directionalShadow.length=D,i.directionalShadowMap.length=D,i.directionalShadowMatrix.length=D,i.pointShadow.length=T,i.pointShadowMap.length=T,i.pointShadowMatrix.length=T,i.spotShadow.length=y,i.spotShadowMap.length=y,i.spotLightMatrix.length=y+S-k,i.spotLightMap.length=S,i.numSpotLightShadowsWithMaps=k,i.numLightProbes=P,L.sunLength=h,L.directionalLength=p,L.pointLength=m,L.spotLength=x,L.rectAreaLength=I,L.hemiLength=M,L.numSunShadows=g,L.numDirectionalShadows=D,L.numPointShadows=T,L.numSpotShadows=y,L.numSpotMaps=S,L.numLightProbes=P,i.version=cU++)}function c(l,u){let d=0,f=0,h=0,g=0,E=0,p=0,m=u.matrixWorldInverse;for(let x=0,I=l.length;x<I;x++){let M=l[x];if(M.isSunLight){let D=i.sun[d];D.direction.setFromMatrixPosition(M.matrixWorld),D.direction.transformDirection(m),d++}else if(M.isDirectionalLight){let D=i.directional[f];D.direction.setFromMatrixPosition(M.matrixWorld),r.setFromMatrixPosition(M.target.matrixWorld),D.direction.sub(r),D.direction.transformDirection(m),f++}else if(M.isSpotLight){let D=i.spot[g];D.position.setFromMatrixPosition(M.matrixWorld),D.position.applyMatrix4(m),D.direction.setFromMatrixPosition(M.matrixWorld),r.setFromMatrixPosition(M.target.matrixWorld),D.direction.sub(r),D.direction.transformDirection(m),g++}else if(M.isRectAreaLight){let D=i.rectArea[E];D.position.setFromMatrixPosition(M.matrixWorld),D.position.applyMatrix4(m),o.identity(),s.copy(M.matrixWorld),s.premultiply(m),o.extractRotation(s),D.halfWidth.set(M.width*.5,0,0),D.halfHeight.set(0,M.height*.5,0),D.halfWidth.applyMatrix4(o),D.halfHeight.applyMatrix4(o),E++}else if(M.isPointLight){let D=i.point[h];D.position.setFromMatrixPosition(M.matrixWorld),D.position.applyMatrix4(m),h++}else if(M.isHemisphereLight){let D=i.hemi[p];D.direction.setFromMatrixPosition(M.matrixWorld),D.direction.transformDirection(m),p++}}}return{setup:a,setupView:c,state:i}}function zw(n){let e=new uU(n),t=[],i=[],r=[];function s(d){u.camera=d,t.length=0,i.length=0,r.length=0}function o(d){d.isLightProbeGrid?r.push(d):t.push(d)}function a(d){i.push(d)}function c(){e.setup(t),r.sort((d,f)=>d.priority-f.priority||d.id-f.id)}function l(d){e.setupView(t,d)}let u={lightsArray:t,shadowsArray:i,lightProbeGridArray:r,camera:null,lights:e,transmissionRenderTarget:{},textureUnits:0};return{init:s,state:u,setupLights:c,setupLightsView:l,pushLight:o,pushShadow:a}}function dU(n){let e=new WeakMap;function t(r,s=0){let o=e.get(r),a;return o===void 0?(a=new zw(n),e.set(r,[a])):s>=o.length?(a=new zw(n),o.push(a)):a=o[s],a}function i(){e=new WeakMap}return{get:t,dispose:i}}var fU=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,hU=`uniform sampler2D shadow_pass;
uniform vec2 resolution;
uniform float radius;
void main() {
	const float samples = float( VSM_SAMPLES );
	float mean = 0.0;
	float squared_mean = 0.0;
	float uvStride = samples <= 1.0 ? 0.0 : 2.0 / ( samples - 1.0 );
	float uvStart = samples <= 1.0 ? 0.0 : - 1.0;
	for ( float i = 0.0; i < samples; i ++ ) {
		float uvOffset = uvStart + i * uvStride;
		#ifdef HORIZONTAL_PASS
			vec2 distribution = texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( uvOffset, 0.0 ) * radius ) / resolution ).rg;
			mean += distribution.x;
			squared_mean += distribution.y * distribution.y + distribution.x * distribution.x;
		#else
			float depth = texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( 0.0, uvOffset ) * radius ) / resolution ).r;
			mean += depth;
			squared_mean += depth * depth;
		#endif
	}
	mean = mean / samples;
	squared_mean = squared_mean / samples;
	float std_dev = sqrt( max( 0.0, squared_mean - mean * mean ) );
	gl_FragColor = vec4( mean, std_dev, 0.0, 1.0 );
}`,pU=[new F(1,0,0),new F(-1,0,0),new F(0,1,0),new F(0,-1,0),new F(0,0,1),new F(0,0,-1)],mU=[new F(0,-1,0),new F(0,-1,0),new F(0,0,1),new F(0,0,-1),new F(0,-1,0),new F(0,-1,0)],Gw=new wt,jl=new F,l0=new F;function gU(n,e,t){let i=new is,r=new tt,s=new tt,o=new Lt,a=new fh,c=new hh,l={},u=t.maxTextureSize,d={[ls]:gn,[gn]:ls,[ai]:ai},f=new ir({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new tt},radius:{value:4}},vertexShader:fU,fragmentShader:hU}),h=f.clone();h.defines.HORIZONTAL_PASS=1;let g=new Ln;g.setAttribute("position",new ni(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let E=new lt(g,f),p=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=ao;let m=this.type;this.render=function(T,y,S){if(p.enabled===!1||p.autoUpdate===!1&&p.needsUpdate===!1||T.length===0)return;this.type===Fb&&(ke("WebGLShadowMap: PCFSoftShadowMap has been removed. Using PCFShadowMap instead."),this.type=ao);let k=n.getRenderTarget(),P=n.getActiveCubeFace(),L=n.getActiveMipmapLevel(),U=n.state;U.setBlending(co),U.buffers.depth.getReversed()===!0?U.buffers.color.setClear(0,0,0,0):U.buffers.color.setClear(1,1,1,1),U.buffers.depth.setTest(!0),U.setScissorTest(!1);let $=m!==this.type;$&&y.traverse(function(N){N.material&&(Array.isArray(N.material)?N.material.forEach(j=>j.needsUpdate=!0):N.material.needsUpdate=!0)});for(let N=0,j=T.length;N<j;N++){let Z=T[N],G=Z.shadow;if(G===void 0){ke("WebGLShadowMap:",Z,"has no shadow.");continue}if(G.autoUpdate===!1&&G.needsUpdate===!1)continue;r.copy(G.mapSize);let se=G.getFrameExtents();r.multiply(se),s.copy(G.mapSize),(r.x>u||r.y>u)&&(r.x>u&&(s.x=Math.floor(u/se.x),r.x=s.x*se.x,G.mapSize.x=s.x),r.y>u&&(s.y=Math.floor(u/se.y),r.y=s.y*se.y,G.mapSize.y=s.y));let q=n.state.buffers.depth.getReversed();if(G.camera._reversedDepth=q,G.map===null||$===!0){if(G.map!==null&&(G.map.depthTexture!==null&&(G.map.depthTexture.dispose(),G.map.depthTexture=null),G.map.dispose()),this.type===Wa){if(Z.isPointLight){ke("WebGLShadowMap: VSM shadow maps are not supported for PointLights. Use PCF or BasicShadowMap instead.");continue}G.map=new ii(r.x,r.y,{format:us,type:Hi,minFilter:On,magFilter:On,generateMipmaps:!1}),G.map.texture.name=Z.name+".shadowMap",G.map.depthTexture=new Dr(r.x,r.y,_i),G.map.depthTexture.name=Z.name+".shadowMapDepth",G.map.depthTexture.format=Tr,G.map.depthTexture.compareFunction=null,G.map.depthTexture.minFilter=on,G.map.depthTexture.magFilter=on}else Z.isPointLight?(G.map=new $l(r.x),G.map.depthTexture=new wl(r.x,Bi)):(G.map=new ii(r.x,r.y),G.map.depthTexture=new Dr(r.x,r.y,Bi)),G.map.depthTexture.name=Z.name+".shadowMap",G.map.depthTexture.format=Tr,this.type===ao?(G.map.depthTexture.compareFunction=q?Zv:Yv,G.map.depthTexture.minFilter=On,G.map.depthTexture.magFilter=On):(G.map.depthTexture.compareFunction=null,G.map.depthTexture.minFilter=on,G.map.depthTexture.magFilter=on);G.camera.updateProjectionMatrix()}G.map.isWebGLCubeRenderTarget!==!0&&(G.map.width!==r.x||G.map.height!==r.y)&&G.map.setSize(r.x,r.y);let C=G.map.isWebGLCubeRenderTarget?6:G.getViewportCount();Z.isPointLight!==!0&&G.updateMatrices(Z,S);let w=(G.camera.layers.mask&4294967294)!==0?G.camera.layers:S.layers;for(let ee=0;ee<C;ee++){let le=G.getCamera(ee);if(Z.isPointLight){let H=G.camera,te=G.matrix,ie=Z.distance||H.far;ie!==H.far&&(H.far=ie,H.updateProjectionMatrix()),jl.setFromMatrixPosition(Z.matrixWorld),H.position.copy(jl),l0.copy(H.position),l0.add(pU[ee]),H.up.copy(mU[ee]),H.lookAt(l0),H.updateMatrixWorld(),te.makeTranslation(-jl.x,-jl.y,-jl.z),Gw.multiplyMatrices(H.projectionMatrix,H.matrixWorldInverse),G._frustum.setFromProjectionMatrix(Gw,H.coordinateSystem,H.reversedDepth)}if(G.map.isWebGLCubeRenderTarget)n.setRenderTarget(G.map,ee),n.clear();else{ee===0&&(n.setRenderTarget(G.map),n.clear());let H=G.getViewport(ee);o.set(s.x*H.x,s.y*H.y,s.x*H.z,s.y*H.w),U.viewport(o)}i=G.getFrustum(ee),M(y,S,le,Z,w,this.type)}G.isPointLightShadow!==!0&&this.type===Wa&&x(G,S),G.needsUpdate=!1}m=this.type,p.needsUpdate=!1,n.setRenderTarget(k,P,L)};function x(T,y){let S=e.update(E);f.defines.VSM_SAMPLES!==T.blurSamples&&(f.defines.VSM_SAMPLES=T.blurSamples,h.defines.VSM_SAMPLES=T.blurSamples,f.needsUpdate=!0,h.needsUpdate=!0),T.mapPass===null?T.mapPass=new ii(r.x,r.y,{format:us,type:Hi}):(T.mapPass.width!==T.map.width||T.mapPass.height!==T.map.height)&&T.mapPass.setSize(T.map.width,T.map.height),f.uniforms.shadow_pass.value=T.map.depthTexture,f.uniforms.resolution.value.set(T.map.width,T.map.height),f.uniforms.radius.value=T.radius,n.setRenderTarget(T.mapPass),n.clear(),n.renderBufferDirect(y,null,S,f,E,null),h.uniforms.shadow_pass.value=T.mapPass.texture,h.uniforms.resolution.value.set(T.map.width,T.map.height),h.uniforms.radius.value=T.radius,n.setRenderTarget(T.map),n.clear(),n.renderBufferDirect(y,null,S,h,E,null)}function I(T,y,S,k){let P=null,L=S.isPointLight===!0?T.customDistanceMaterial:T.customDepthMaterial;if(L!==void 0)P=L;else if(P=S.isPointLight===!0?c:a,n.localClippingEnabled&&y.clipShadows===!0&&Array.isArray(y.clippingPlanes)&&y.clippingPlanes.length!==0||y.displacementMap&&y.displacementScale!==0||y.alphaMap&&y.alphaTest>0||y.map&&y.alphaTest>0||y.alphaToCoverage===!0){let U=P.uuid,$=y.uuid,N=l[U];N===void 0&&(N={},l[U]=N);let j=N[$];j===void 0&&(j=P.clone(),N[$]=j,y.addEventListener("dispose",D)),P=j}if(P.visible=y.visible,P.wireframe=y.wireframe,k===Wa?P.side=y.shadowSide!==null?y.shadowSide:y.side:P.side=y.shadowSide!==null?y.shadowSide:d[y.side],P.alphaMap=y.alphaMap,P.alphaTest=y.alphaToCoverage===!0?.5:y.alphaTest,P.map=y.map,P.clipShadows=y.clipShadows,P.clippingPlanes=y.clippingPlanes,P.clipIntersection=y.clipIntersection,P.displacementMap=y.displacementMap,P.displacementScale=y.displacementScale,P.displacementBias=y.displacementBias,P.wireframeLinewidth=y.wireframeLinewidth,P.linewidth=y.linewidth,S.isPointLight===!0&&P.isMeshDistanceMaterial===!0){let U=n.properties.get(P);U.light=S}return P}function M(T,y,S,k,P,L){if(T.visible===!1)return;if(T.layers.test(P)&&(T.isMesh||T.isLine||T.isPoints)&&(T.castShadow||T.receiveShadow&&L===Wa)&&(!T.frustumCulled||T.intersectsFrustum(i))){T.modelViewMatrix.multiplyMatrices(S.matrixWorldInverse,T.matrixWorld);let N=e.update(T),j=T.material;if(Array.isArray(j)){let Z=N.groups;for(let G=0,se=Z.length;G<se;G++){let q=Z[G],C=j[q.materialIndex];if(C&&C.visible){let w=I(T,C,k,L);T.onBeforeShadow(n,T,y,S,N,w,q),n.renderBufferDirect(S,null,N,w,T,q),T.onAfterShadow(n,T,y,S,N,w,q)}}}else if(j.visible){let Z=I(T,j,k,L);T.onBeforeShadow(n,T,y,S,N,Z,null),n.renderBufferDirect(S,null,N,Z,T,null),T.onAfterShadow(n,T,y,S,N,Z,null)}}let $=T.children;for(let N=0,j=$.length;N<j;N++)M($[N],y,S,k,P,L)}function D(T){T.target.removeEventListener("dispose",D);for(let S in l){let k=l[S],P=T.target.uuid;P in k&&(k[P].dispose(),delete k[P])}}}function yU(n,e){function t(){let A=!1,J=new Lt,X=null,me=new Lt(0,0,0,0);return{setMask:function(ue){X!==ue&&!A&&(n.colorMask(ue,ue,ue,ue),X=ue)},setLocked:function(ue){A=ue},setClear:function(ue,fe,Re,Ke,ce){ce===!0&&(ue*=Ke,fe*=Ke,Re*=Ke),J.set(ue,fe,Re,Ke),me.equals(J)===!1&&(n.clearColor(ue,fe,Re,Ke),me.copy(J))},reset:function(){A=!1,X=null,me.set(-1,0,0,0)}}}function i(){let A=!1,J=!1,X=null,me=null,ue=null;return{setReversed:function(fe){if(J!==fe){let Re=e.get("EXT_clip_control");fe?Re.clipControlEXT(Re.LOWER_LEFT_EXT,Re.ZERO_TO_ONE_EXT):Re.clipControlEXT(Re.LOWER_LEFT_EXT,Re.NEGATIVE_ONE_TO_ONE_EXT),J=fe;let Ke=ue;ue=null,this.setClear(Ke)}},getReversed:function(){return J},setTest:function(fe){fe?ne(n.DEPTH_TEST):be(n.DEPTH_TEST)},setMask:function(fe){X!==fe&&!A&&(n.depthMask(fe),X=fe)},setFunc:function(fe){if(J&&(fe=gw[fe]),me!==fe){switch(fe){case Jf:n.depthFunc(n.NEVER);break;case Qf:n.depthFunc(n.ALWAYS);break;case eh:n.depthFunc(n.LESS);break;case Ra:n.depthFunc(n.LEQUAL);break;case th:n.depthFunc(n.EQUAL);break;case nh:n.depthFunc(n.GEQUAL);break;case ih:n.depthFunc(n.GREATER);break;case rh:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}me=fe}},setLocked:function(fe){A=fe},setClear:function(fe){ue!==fe&&(ue=fe,J&&(fe=1-fe),n.clearDepth(fe))},reset:function(){A=!1,X=null,me=null,ue=null,J=!1}}}function r(){let A=!1,J=null,X=null,me=null,ue=null,fe=null,Re=null,Ke=null,ce=null;return{setTest:function(Pe){A||(Pe?ne(n.STENCIL_TEST):be(n.STENCIL_TEST))},setMask:function(Pe){J!==Pe&&!A&&(n.stencilMask(Pe),J=Pe)},setFunc:function(Pe,Ye,xe){(X!==Pe||me!==Ye||ue!==xe)&&(n.stencilFunc(Pe,Ye,xe),X=Pe,me=Ye,ue=xe)},setOp:function(Pe,Ye,xe){(fe!==Pe||Re!==Ye||Ke!==xe)&&(n.stencilOp(Pe,Ye,xe),fe=Pe,Re=Ye,Ke=xe)},setLocked:function(Pe){A=Pe},setClear:function(Pe){ce!==Pe&&(n.clearStencil(Pe),ce=Pe)},reset:function(){A=!1,J=null,X=null,me=null,ue=null,fe=null,Re=null,Ke=null,ce=null}}}let s=new t,o=new i,a=new r,c={},l=new WeakMap,u={},d={},f={},h=new WeakMap,g=[],E=null,p=!1,m=null,x=null,I=null,M=null,D=null,T=null,y=null,S=new Xe(0,0,0),k=0,P=!1,L=null,U=null,$=null,N=null,j=null,Z=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),G=!1,se=0,q=n.getParameter(n.VERSION);q.indexOf("WebGL")!==-1?(se=parseFloat(/^WebGL (\d)/.exec(q)[1]),G=se>=1):q.indexOf("OpenGL ES")!==-1&&(se=parseFloat(/^OpenGL ES (\d)/.exec(q)[1]),G=se>=2);let C=null,w={},ee=n.getParameter(n.SCISSOR_BOX),le=n.getParameter(n.VIEWPORT),H=new Lt().fromArray(ee),te=new Lt().fromArray(le);function ie(A,J,X,me){let ue=new Uint8Array(4),fe=n.createTexture();n.bindTexture(A,fe),n.texParameteri(A,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(A,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let Re=0;Re<X;Re++)A===n.TEXTURE_3D||A===n.TEXTURE_2D_ARRAY?n.texImage3D(J,0,n.RGBA,1,1,me,0,n.RGBA,n.UNSIGNED_BYTE,ue):n.texImage2D(J+Re,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,ue);return fe}let re={};re[n.TEXTURE_2D]=ie(n.TEXTURE_2D,n.TEXTURE_2D,1),re[n.TEXTURE_CUBE_MAP]=ie(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),re[n.TEXTURE_2D_ARRAY]=ie(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),re[n.TEXTURE_3D]=ie(n.TEXTURE_3D,n.TEXTURE_3D,1,1),s.setClear(0,0,0,1),o.setClear(1),a.setClear(0),ne(n.DEPTH_TEST),o.setFunc(Ra),Dt(!1),ut(Av),ne(n.CULL_FACE),ft(co);function ne(A){u[A]!==!0&&(n.enable(A),u[A]=!0)}function be(A){u[A]!==!1&&(n.disable(A),u[A]=!1)}function $e(A,J){return f[A]!==J?(n.bindFramebuffer(A,J),f[A]=J,A===n.DRAW_FRAMEBUFFER&&(f[n.FRAMEBUFFER]=J),A===n.FRAMEBUFFER&&(f[n.DRAW_FRAMEBUFFER]=J),!0):!1}function Ee(A,J){let X=g,me=!1;if(A){X=h.get(J),X===void 0&&(X=[],h.set(J,X));let ue=A.textures;if(X.length!==ue.length||X[0]!==n.COLOR_ATTACHMENT0){for(let fe=0,Re=ue.length;fe<Re;fe++)X[fe]=n.COLOR_ATTACHMENT0+fe;X.length=ue.length,me=!0}}else X[0]!==n.BACK&&(X[0]=n.BACK,me=!0);me&&n.drawBuffers(X)}function Oe(A){return E!==A?(n.useProgram(A),E=A,!0):!1}let ze={[lo]:n.FUNC_ADD,[Ub]:n.FUNC_SUBTRACT,[Bb]:n.FUNC_REVERSE_SUBTRACT};ze[Hb]=n.MIN,ze[Vb]=n.MAX;let we={[zb]:n.ZERO,[Gb]:n.ONE,[jb]:n.SRC_COLOR,[Ov]:n.SRC_ALPHA,[Zb]:n.SRC_ALPHA_SATURATE,[Xb]:n.DST_COLOR,[$b]:n.DST_ALPHA,[Wb]:n.ONE_MINUS_SRC_COLOR,[Lv]:n.ONE_MINUS_SRC_ALPHA,[Yb]:n.ONE_MINUS_DST_COLOR,[qb]:n.ONE_MINUS_DST_ALPHA,[Kb]:n.CONSTANT_COLOR,[Jb]:n.ONE_MINUS_CONSTANT_COLOR,[Qb]:n.CONSTANT_ALPHA,[ew]:n.ONE_MINUS_CONSTANT_ALPHA};function ft(A,J,X,me,ue,fe,Re,Ke,ce,Pe){if(A===co){p===!0&&(be(n.BLEND),p=!1);return}if(p===!1&&(ne(n.BLEND),p=!0),A!==kb){if(A!==m||Pe!==P){if((x!==lo||D!==lo)&&(n.blendEquation(n.FUNC_ADD),x=lo,D=lo),Pe)switch(A){case $a:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Rv:n.blendFunc(n.ONE,n.ONE);break;case Nv:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case Pv:n.blendFuncSeparate(n.DST_COLOR,n.ONE_MINUS_SRC_ALPHA,n.ZERO,n.ONE);break;default:He("WebGLState: Invalid blending: ",A);break}else switch(A){case $a:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Rv:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE,n.ONE,n.ONE);break;case Nv:He("WebGLState: SubtractiveBlending requires material.premultipliedAlpha = true");break;case Pv:He("WebGLState: MultiplyBlending requires material.premultipliedAlpha = true");break;default:He("WebGLState: Invalid blending: ",A);break}I=null,M=null,T=null,y=null,S.set(0,0,0),k=0,m=A,P=Pe}return}ue=ue||J,fe=fe||X,Re=Re||me,(J!==x||ue!==D)&&(n.blendEquationSeparate(ze[J],ze[ue]),x=J,D=ue),(X!==I||me!==M||fe!==T||Re!==y)&&(n.blendFuncSeparate(we[X],we[me],we[fe],we[Re]),I=X,M=me,T=fe,y=Re),(Ke.equals(S)===!1||ce!==k)&&(n.blendColor(Ke.r,Ke.g,Ke.b,ce),S.copy(Ke),k=ce),m=A,P=!1}function ht(A,J){A.side===ai?be(n.CULL_FACE):ne(n.CULL_FACE);let X=A.side===gn;J&&(X=!X),Dt(X),A.blending===$a&&A.transparent===!1?ft(co):ft(A.blending,A.blendEquation,A.blendSrc,A.blendDst,A.blendEquationAlpha,A.blendSrcAlpha,A.blendDstAlpha,A.blendColor,A.blendAlpha,A.premultipliedAlpha),o.setFunc(A.depthFunc),o.setTest(A.depthTest),o.setMask(A.depthWrite),s.setMask(A.colorWrite);let me=A.stencilWrite;a.setTest(me),me&&(a.setMask(A.stencilWriteMask),a.setFunc(A.stencilFunc,A.stencilRef,A.stencilFuncMask),a.setOp(A.stencilFail,A.stencilZFail,A.stencilZPass)),Et(A.polygonOffset,A.polygonOffsetFactor,A.polygonOffsetUnits),A.alphaToCoverage===!0?ne(n.SAMPLE_ALPHA_TO_COVERAGE):be(n.SAMPLE_ALPHA_TO_COVERAGE)}function Dt(A){L!==A&&(A?n.frontFace(n.CW):n.frontFace(n.CCW),L=A)}function ut(A){A!==Ob?(ne(n.CULL_FACE),A!==U&&(A===Av?n.cullFace(n.BACK):A===Lb?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):be(n.CULL_FACE),U=A}function Kt(A){A!==$&&(G&&n.lineWidth(A),$=A)}function Et(A,J,X){A?(ne(n.POLYGON_OFFSET_FILL),(N!==J||j!==X)&&(N=J,j=X,o.getReversed()&&(J=-J,X=-X),n.polygonOffset(J,X))):be(n.POLYGON_OFFSET_FILL)}function Fn(A){A?ne(n.SCISSOR_TEST):be(n.SCISSOR_TEST)}function kn(A){A===void 0&&(A=n.TEXTURE0+Z-1),C!==A&&(n.activeTexture(A),C=A)}function Un(A,J,X){X===void 0&&(C===null?X=n.TEXTURE0+Z-1:X=C);let me=w[X];me===void 0&&(me={type:void 0,texture:void 0},w[X]=me),(me.type!==A||me.texture!==J)&&(C!==X&&(n.activeTexture(X),C=X),n.bindTexture(A,J||re[A]),me.type=A,me.texture=J)}function O(){let A=w[C];A!==void 0&&A.type!==void 0&&(n.bindTexture(A.type,null),A.type=void 0,A.texture=void 0)}function Bn(){try{n.compressedTexImage2D(...arguments)}catch(A){He("WebGLState:",A)}}function Tt(){try{n.compressedTexImage3D(...arguments)}catch(A){He("WebGLState:",A)}}function It(){try{n.texSubImage2D(...arguments)}catch(A){He("WebGLState:",A)}}function _e(){try{n.texSubImage3D(...arguments)}catch(A){He("WebGLState:",A)}}function Ut(){try{n.compressedTexSubImage2D(...arguments)}catch(A){He("WebGLState:",A)}}function Ne(){try{n.compressedTexSubImage3D(...arguments)}catch(A){He("WebGLState:",A)}}function Ue(){try{n.texStorage2D(...arguments)}catch(A){He("WebGLState:",A)}}function b(){try{n.texStorage3D(...arguments)}catch(A){He("WebGLState:",A)}}function v(){try{n.texImage2D(...arguments)}catch(A){He("WebGLState:",A)}}function V(){try{n.texImage3D(...arguments)}catch(A){He("WebGLState:",A)}}function oe(A){return d[A]!==void 0?d[A]:n.getParameter(A)}function Q(A,J){d[A]!==J&&(n.pixelStorei(A,J),d[A]=J)}function de(A){H.equals(A)===!1&&(n.scissor(A.x,A.y,A.z,A.w),H.copy(A))}function ye(A){te.equals(A)===!1&&(n.viewport(A.x,A.y,A.z,A.w),te.copy(A))}function Y(A,J){let X=l.get(J);X===void 0&&(X=new WeakMap,l.set(J,X));let me=X.get(A);me===void 0&&(me=n.getUniformBlockIndex(J,A.name),n.uniformBlockBinding(J,me,me),X.set(A,me))}function K(A,J,X){let ue=l.get(J).get(A);c[ue]!==X&&(n.bindBufferBase(n.UNIFORM_BUFFER,ue,X),c[ue]=X)}function pe(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),o.setReversed(!1),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),n.pixelStorei(n.PACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,!1),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,!1),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,n.BROWSER_DEFAULT_WEBGL),n.pixelStorei(n.PACK_ROW_LENGTH,0),n.pixelStorei(n.PACK_SKIP_PIXELS,0),n.pixelStorei(n.PACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_ROW_LENGTH,0),n.pixelStorei(n.UNPACK_IMAGE_HEIGHT,0),n.pixelStorei(n.UNPACK_SKIP_PIXELS,0),n.pixelStorei(n.UNPACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_SKIP_IMAGES,0),u={},d={},C=null,w={},f={},c={},h=new WeakMap,g=[],E=null,p=!1,m=null,x=null,I=null,M=null,D=null,T=null,y=null,S=new Xe(0,0,0),k=0,P=!1,L=null,U=null,$=null,N=null,j=null,H.set(0,0,n.canvas.width,n.canvas.height),te.set(0,0,n.canvas.width,n.canvas.height),s.reset(),o.reset(),a.reset()}return{buffers:{color:s,depth:o,stencil:a},enable:ne,disable:be,bindFramebuffer:$e,drawBuffers:Ee,useProgram:Oe,setBlending:ft,setMaterial:ht,setFlipSided:Dt,setCullFace:ut,setLineWidth:Kt,setPolygonOffset:Et,setScissorTest:Fn,activeTexture:kn,bindTexture:Un,unbindTexture:O,compressedTexImage2D:Bn,compressedTexImage3D:Tt,texImage2D:v,texImage3D:V,pixelStorei:Q,getParameter:oe,updateUBOMapping:Y,uniformBlockBinding:K,texStorage2D:Ue,texStorage3D:b,texSubImage2D:It,texSubImage3D:_e,compressedTexSubImage2D:Ut,compressedTexSubImage3D:Ne,scissor:de,viewport:ye,reset:pe}}function vU(n,e,t,i,r,s,o){let a=e.has("WEBGL_multisampled_render_to_texture")?e.get("WEBGL_multisampled_render_to_texture"):null,c=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),l=new tt,u=new WeakMap,d=new Set,f,h=new WeakMap,g=new Set,E=new FinalizationRegistry(b=>g.delete(b)),p=!1;try{p=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function m(b,v){return p?new OffscreenCanvas(b,v):Oa("canvas")}function x(b,v,V){let oe=1,Q=Ue(b);if((Q.width>V||Q.height>V)&&(oe=V/Math.max(Q.width,Q.height)),oe<1)if(typeof HTMLImageElement<"u"&&b instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&b instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&b instanceof ImageBitmap||typeof VideoFrame<"u"&&b instanceof VideoFrame){let de=Math.floor(oe*Q.width),ye=Math.floor(oe*Q.height);f===void 0&&(f=m(de,ye));let Y=v?m(de,ye):f;return Y.width=de,Y.height=ye,Y.getContext("2d").drawImage(b,0,0,de,ye),ke("WebGLRenderer: Texture has been resized from ("+Q.width+"x"+Q.height+") to ("+de+"x"+ye+")."),Y}else return"data"in b&&ke("WebGLRenderer: Image in DataTexture is too big ("+Q.width+"x"+Q.height+")."),b;return b}function I(b){return b.generateMipmaps}function M(b){n.generateMipmap(b)}function D(b){return b.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:b.isWebGL3DRenderTarget?n.TEXTURE_3D:b.isWebGLArrayRenderTarget||b.isCompressedArrayTexture?n.TEXTURE_2D_ARRAY:n.TEXTURE_2D}function T(b,v,V,oe,Q,de=!1){if(b!==null){if(n[b]!==void 0)return n[b];ke("WebGLRenderer: Attempt to use non-existing WebGL internal format '"+b+"'")}let ye;oe&&(ye=e.get("EXT_texture_norm16"),ye||ke("WebGLRenderer: Unable to use normalized textures without EXT_texture_norm16 extension"));let Y=v;if(v===n.RED&&(V===n.FLOAT&&(Y=n.R32F),V===n.HALF_FLOAT&&(Y=n.R16F),V===n.UNSIGNED_BYTE&&(Y=n.R8),V===n.UNSIGNED_SHORT&&ye&&(Y=ye.R16_EXT),V===n.SHORT&&ye&&(Y=ye.R16_SNORM_EXT)),v===n.RED_INTEGER&&(V===n.UNSIGNED_BYTE&&(Y=n.R8UI),V===n.UNSIGNED_SHORT&&(Y=n.R16UI),V===n.UNSIGNED_INT&&(Y=n.R32UI),V===n.BYTE&&(Y=n.R8I),V===n.SHORT&&(Y=n.R16I),V===n.INT&&(Y=n.R32I)),v===n.RG&&(V===n.FLOAT&&(Y=n.RG32F),V===n.HALF_FLOAT&&(Y=n.RG16F),V===n.UNSIGNED_BYTE&&(Y=n.RG8),V===n.UNSIGNED_SHORT&&ye&&(Y=ye.RG16_EXT),V===n.SHORT&&ye&&(Y=ye.RG16_SNORM_EXT)),v===n.RG_INTEGER&&(V===n.UNSIGNED_BYTE&&(Y=n.RG8UI),V===n.UNSIGNED_SHORT&&(Y=n.RG16UI),V===n.UNSIGNED_INT&&(Y=n.RG32UI),V===n.BYTE&&(Y=n.RG8I),V===n.SHORT&&(Y=n.RG16I),V===n.INT&&(Y=n.RG32I)),v===n.RGB_INTEGER&&(V===n.UNSIGNED_BYTE&&(Y=n.RGB8UI),V===n.UNSIGNED_SHORT&&(Y=n.RGB16UI),V===n.UNSIGNED_INT&&(Y=n.RGB32UI),V===n.BYTE&&(Y=n.RGB8I),V===n.SHORT&&(Y=n.RGB16I),V===n.INT&&(Y=n.RGB32I)),v===n.RGBA_INTEGER&&(V===n.UNSIGNED_BYTE&&(Y=n.RGBA8UI),V===n.UNSIGNED_SHORT&&(Y=n.RGBA16UI),V===n.UNSIGNED_INT&&(Y=n.RGBA32UI),V===n.BYTE&&(Y=n.RGBA8I),V===n.SHORT&&(Y=n.RGBA16I),V===n.INT&&(Y=n.RGBA32I)),v===n.RGB&&(V===n.UNSIGNED_SHORT&&ye&&(Y=ye.RGB16_EXT),V===n.SHORT&&ye&&(Y=ye.RGB16_SNORM_EXT),V===n.UNSIGNED_INT_5_9_9_9_REV&&(Y=n.RGB9_E5),V===n.UNSIGNED_INT_10F_11F_11F_REV&&(Y=n.R11F_G11F_B10F)),v===n.RGBA){let K=de?pl:st.getTransfer(Q);V===n.FLOAT&&(Y=n.RGBA32F),V===n.HALF_FLOAT&&(Y=n.RGBA16F),V===n.UNSIGNED_BYTE&&(Y=K===_t?n.SRGB8_ALPHA8:n.RGBA8),V===n.UNSIGNED_SHORT&&ye&&(Y=ye.RGBA16_EXT),V===n.SHORT&&ye&&(Y=ye.RGBA16_SNORM_EXT),V===n.UNSIGNED_SHORT_4_4_4_4&&(Y=n.RGBA4),V===n.UNSIGNED_SHORT_5_5_5_1&&(Y=n.RGB5_A1)}return(Y===n.R16F||Y===n.R32F||Y===n.RG16F||Y===n.RG32F||Y===n.RGBA16F||Y===n.RGBA32F)&&e.get("EXT_color_buffer_float"),Y}function y(b,v){let V;return b?v===null||v===Bi||v===fo?V=n.DEPTH24_STENCIL8:v===_i?V=n.DEPTH32F_STENCIL8:v===Xa&&(V=n.DEPTH24_STENCIL8,ke("DepthTexture: 16 bit depth attachment is not supported with stencil. Using 24-bit attachment.")):v===null||v===Bi||v===fo?V=n.DEPTH_COMPONENT24:v===_i?V=n.DEPTH_COMPONENT32F:v===Xa&&(V=n.DEPTH_COMPONENT16),V}function S(b,v){return I(b)===!0||b.isFramebufferTexture&&b.minFilter!==on&&b.minFilter!==On?Math.log2(Math.max(v.width,v.height))+1:b.mipmaps.length>0?b.mipmaps.length:b.isCompressedTexture&&Array.isArray(b.image)?v.mipmaps.length:1}function k(b){let v=new WeakRef(b);i.get(b).__ref=v,g.add(v),E.register(b,v,v)}function P(b){let v=i.get(b).__ref;v!==void 0&&(g.delete(v),E.unregister(v))}function L(b){$(b.target)}function U(b){N(b.target)}function $(b){b.removeEventListener("dispose",L),P(b),Z(b),b.isVideoTexture&&u.delete(b),b.isHTMLTexture&&d.delete(b)}function N(b){b.removeEventListener("dispose",U),P(b),se(b)}function j(){for(let b of g){let v=b.deref();v!==void 0&&(v.isRenderTarget===!0?N(v):$(v))}g.clear(),d.clear()}function Z(b){let v=i.get(b);if(v.__webglInit===void 0)return;let V=b.source,oe=h.get(V);if(oe){let Q=oe[v.__cacheKey];Q.usedTimes--,Q.usedTimes===0&&G(b),Object.keys(oe).length===0&&h.delete(V)}i.remove(b)}function G(b){let v=i.get(b);n.deleteTexture(v.__webglTexture);let V=b.source,oe=h.get(V);delete oe[v.__cacheKey],o.memory.textures--}function se(b){let v=i.get(b);v.__depthDisposeCallback&&v.__depthDisposeCallback();let V=b.depthTexture;if(V&&V.renderTarget===b&&$(V),b.isWebGLCubeRenderTarget)for(let Q=0;Q<6;Q++){if(Array.isArray(v.__webglFramebuffer[Q]))for(let de=0;de<v.__webglFramebuffer[Q].length;de++)n.deleteFramebuffer(v.__webglFramebuffer[Q][de]);else n.deleteFramebuffer(v.__webglFramebuffer[Q]);v.__webglDepthbuffer&&n.deleteRenderbuffer(v.__webglDepthbuffer[Q])}else{if(Array.isArray(v.__webglFramebuffer))for(let Q=0;Q<v.__webglFramebuffer.length;Q++)n.deleteFramebuffer(v.__webglFramebuffer[Q]);else n.deleteFramebuffer(v.__webglFramebuffer);if(v.__webglDepthbuffer&&n.deleteRenderbuffer(v.__webglDepthbuffer),v.__webglMultisampledFramebuffer&&n.deleteFramebuffer(v.__webglMultisampledFramebuffer),v.__webglColorRenderbuffer)for(let Q=0;Q<v.__webglColorRenderbuffer.length;Q++)v.__webglColorRenderbuffer[Q]&&n.deleteRenderbuffer(v.__webglColorRenderbuffer[Q]);v.__webglDepthRenderbuffer&&n.deleteRenderbuffer(v.__webglDepthRenderbuffer)}let oe=b.textures;for(let Q=0,de=oe.length;Q<de;Q++){let ye=i.get(oe[Q]);ye.__webglTexture&&(n.deleteTexture(ye.__webglTexture),o.memory.textures--),i.remove(oe[Q])}i.remove(b)}let q=0;function C(){q=0}function w(){return q}function ee(b){q=b}function le(){let b=q;return b>=r.maxTextures&&ke("WebGLTextures: Trying to use "+(b+1)+" texture units while this GPU supports only "+r.maxTextures),q+=1,b}function H(b){let v=[];return v.push(b.wrapS),v.push(b.wrapT),v.push(b.wrapR||0),v.push(b.magFilter),v.push(b.minFilter),v.push(b.anisotropy),v.push(b.internalFormat),v.push(b.format),v.push(b.type),v.push(b.generateMipmaps),v.push(b.mipmapsAutoUpdate),v.push(b.premultiplyAlpha),v.push(b.flipY),v.push(b.unpackAlignment),v.push(b.colorSpace),v.join()}function te(b,v){let V=i.get(b);if(b.isVideoTexture&&Ut(b),b.isRenderTargetTexture===!1&&b.isExternalTexture!==!0&&b.version>0&&V.__version!==b.version){let oe=b.image;if(oe===null)ke("WebGLRenderer: Texture marked for update but no image data found.");else if(oe.complete===!1)ke("WebGLRenderer: Texture marked for update but image is incomplete");else{ht(V,b,v);return}}else b.isExternalTexture&&(V.__webglTexture=b.sourceTexture?b.sourceTexture:null);t.bindTexture(n.TEXTURE_2D,V.__webglTexture,n.TEXTURE0+v)}function ie(b,v){let V=i.get(b);if(b.isRenderTargetTexture===!1&&b.version>0&&V.__version!==b.version){ht(V,b,v);return}else b.isExternalTexture&&(V.__webglTexture=b.sourceTexture?b.sourceTexture:null);t.bindTexture(n.TEXTURE_2D_ARRAY,V.__webglTexture,n.TEXTURE0+v)}function re(b,v){let V=i.get(b);if(b.isRenderTargetTexture===!1&&b.version>0&&V.__version!==b.version){ht(V,b,v);return}t.bindTexture(n.TEXTURE_3D,V.__webglTexture,n.TEXTURE0+v)}function ne(b,v){let V=i.get(b);if(b.version>0&&V.__version!==b.version){Dt(V,b,v);return}t.bindTexture(n.TEXTURE_CUBE_MAP,V.__webglTexture,n.TEXTURE0+v)}let be={[Na]:n.REPEAT,[er]:n.CLAMP_TO_EDGE,[sh]:n.MIRRORED_REPEAT},$e={[on]:n.NEAREST,[iw]:n.NEAREST_MIPMAP_NEAREST,[Fl]:n.NEAREST_MIPMAP_LINEAR,[On]:n.LINEAR,[Dh]:n.LINEAR_MIPMAP_NEAREST,[Ir]:n.LINEAR_MIPMAP_LINEAR},Ee={[aw]:n.NEVER,[Kv]:n.ALWAYS,[cw]:n.LESS,[Yv]:n.LEQUAL,[lw]:n.EQUAL,[Zv]:n.GEQUAL,[uw]:n.GREATER,[dw]:n.NOTEQUAL};function Oe(b,v){if(v.type===_i&&e.has("OES_texture_float_linear")===!1&&(v.magFilter===On||v.magFilter===Dh||v.magFilter===Fl||v.magFilter===Ir||v.minFilter===On||v.minFilter===Dh||v.minFilter===Fl||v.minFilter===Ir)&&ke("WebGLRenderer: Unable to use linear filtering with floating point textures. OES_texture_float_linear not supported on this device."),n.texParameteri(b,n.TEXTURE_WRAP_S,be[v.wrapS]),n.texParameteri(b,n.TEXTURE_WRAP_T,be[v.wrapT]),(b===n.TEXTURE_3D||b===n.TEXTURE_2D_ARRAY)&&n.texParameteri(b,n.TEXTURE_WRAP_R,be[v.wrapR]),n.texParameteri(b,n.TEXTURE_MAG_FILTER,$e[v.magFilter]),n.texParameteri(b,n.TEXTURE_MIN_FILTER,$e[v.minFilter]),v.compareFunction&&(n.texParameteri(b,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(b,n.TEXTURE_COMPARE_FUNC,Ee[v.compareFunction])),e.has("EXT_texture_filter_anisotropic")===!0){if(v.magFilter===on||v.minFilter!==Fl&&v.minFilter!==Ir||v.type===_i&&e.has("OES_texture_float_linear")===!1)return;if(v.anisotropy>1||i.get(v).__currentAnisotropy){let V=e.get("EXT_texture_filter_anisotropic");n.texParameterf(b,V.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(v.anisotropy,r.getMaxAnisotropy())),i.get(v).__currentAnisotropy=v.anisotropy}}}function ze(b,v){let V=!1;b.__webglInit===void 0&&(b.__webglInit=!0,v.addEventListener("dispose",L),k(v));let oe=v.source,Q=h.get(oe);Q===void 0&&(Q={},h.set(oe,Q));let de=H(v);if(de!==b.__cacheKey){Q[de]===void 0&&(Q[de]={texture:n.createTexture(),usedTimes:0},o.memory.textures++,V=!0),Q[de].usedTimes++;let ye=Q[b.__cacheKey];ye!==void 0&&(Q[b.__cacheKey].usedTimes--,ye.usedTimes===0&&G(v)),b.__cacheKey=de,b.__webglTexture=Q[de].texture}return V}function we(b,v,V){return Math.floor(Math.floor(b/V)/v)}function ft(b,v,V,oe){let de=b.updateRanges;if(de.length===0)t.texSubImage2D(n.TEXTURE_2D,0,0,0,v.width,v.height,V,oe,v.data);else{de.sort((A,J)=>A.start-J.start);let ye=0;for(let A=1;A<de.length;A++){let J=de[ye],X=de[A],me=J.start+J.count,ue=we(X.start,v.width,4),fe=we(J.start,v.width,4);X.start<=me+1&&ue===fe&&we(X.start+X.count-1,v.width,4)===ue?J.count=Math.max(J.count,X.start+X.count-J.start):(++ye,de[ye]=X)}de.length=ye+1;let Y=t.getParameter(n.UNPACK_ROW_LENGTH),K=t.getParameter(n.UNPACK_SKIP_PIXELS),pe=t.getParameter(n.UNPACK_SKIP_ROWS);t.pixelStorei(n.UNPACK_ROW_LENGTH,v.width);for(let A=0,J=de.length;A<J;A++){let X=de[A],me=Math.floor(X.start/4),ue=Math.ceil(X.count/4),fe=me%v.width,Re=Math.floor(me/v.width),Ke=ue,ce=1;t.pixelStorei(n.UNPACK_SKIP_PIXELS,fe),t.pixelStorei(n.UNPACK_SKIP_ROWS,Re),t.texSubImage2D(n.TEXTURE_2D,0,fe,Re,Ke,ce,V,oe,v.data)}b.clearUpdateRanges(),t.pixelStorei(n.UNPACK_ROW_LENGTH,Y),t.pixelStorei(n.UNPACK_SKIP_PIXELS,K),t.pixelStorei(n.UNPACK_SKIP_ROWS,pe)}}function ht(b,v,V){let oe=n.TEXTURE_2D;(v.isDataArrayTexture||v.isCompressedArrayTexture)&&(oe=n.TEXTURE_2D_ARRAY),v.isData3DTexture&&(oe=n.TEXTURE_3D);let Q=ze(b,v),de=v.source;t.bindTexture(oe,b.__webglTexture,n.TEXTURE0+V);let ye=i.get(de);if(de.version!==ye.__version||Q===!0){if(t.activeTexture(n.TEXTURE0+V),(typeof ImageBitmap<"u"&&v.image instanceof ImageBitmap)===!1){let ce=st.getPrimaries(st.workingColorSpace),Pe=v.colorSpace===Rr?null:st.getPrimaries(v.colorSpace),Ye=v.colorSpace===Rr||ce===Pe?n.NONE:n.BROWSER_DEFAULT_WEBGL;t.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,v.flipY),t.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,v.premultiplyAlpha),t.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,Ye)}t.pixelStorei(n.UNPACK_ALIGNMENT,v.unpackAlignment);let K=x(v.image,!1,r.maxTextureSize);K=Ne(v,K);let pe=s.convert(v.format,v.colorSpace),A=s.convert(v.type),J=T(v.internalFormat,pe,A,v.normalized,v.colorSpace,v.isVideoTexture);Oe(oe,v);let X,me=v.mipmaps,ue=v.isVideoTexture!==!0,fe=ye.__version===void 0||Q===!0,Re=de.dataReady,Ke=S(v,K);if(v.isDepthTexture)J=y(v.format===Ar,v.type),fe&&(ue?t.texStorage2D(n.TEXTURE_2D,1,J,K.width,K.height):t.texImage2D(n.TEXTURE_2D,0,J,K.width,K.height,0,pe,A,null));else if(v.isDataTexture)if(me.length>0){ue&&fe&&t.texStorage2D(n.TEXTURE_2D,Ke,J,me[0].width,me[0].height);for(let ce=0,Pe=me.length;ce<Pe;ce++)X=me[ce],ue?Re&&t.texSubImage2D(n.TEXTURE_2D,ce,0,0,X.width,X.height,pe,A,X.data):t.texImage2D(n.TEXTURE_2D,ce,J,X.width,X.height,0,pe,A,X.data);v.generateMipmaps=!1}else ue?(fe&&t.texStorage2D(n.TEXTURE_2D,Ke,J,K.width,K.height),Re&&ft(v,K,pe,A)):t.texImage2D(n.TEXTURE_2D,0,J,K.width,K.height,0,pe,A,K.data);else if(v.isCompressedTexture)if(v.isCompressedArrayTexture){ue&&fe&&t.texStorage3D(n.TEXTURE_2D_ARRAY,Ke,J,me[0].width,me[0].height,K.depth);for(let ce=0,Pe=me.length;ce<Pe;ce++)if(X=me[ce],v.format!==Vi)if(pe!==null)if(ue){if(Re)if(v.layerUpdates.size>0){let Ye=a0(X.width,X.height,v.format,v.type);for(let xe of v.layerUpdates){let xt=X.data.subarray(xe*Ye/X.data.BYTES_PER_ELEMENT,(xe+1)*Ye/X.data.BYTES_PER_ELEMENT);t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,ce,0,0,xe,X.width,X.height,1,pe,xt)}}else t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,ce,0,0,0,X.width,X.height,K.depth,pe,X.data)}else t.compressedTexImage3D(n.TEXTURE_2D_ARRAY,ce,J,X.width,X.height,K.depth,0,X.data,0,0);else ke("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()");else ue?Re&&t.texSubImage3D(n.TEXTURE_2D_ARRAY,ce,0,0,0,X.width,X.height,K.depth,pe,A,X.data):t.texImage3D(n.TEXTURE_2D_ARRAY,ce,J,X.width,X.height,K.depth,0,pe,A,X.data);v.layerUpdates.size>0&&v.clearLayerUpdates()}else{ue&&fe&&t.texStorage2D(n.TEXTURE_2D,Ke,J,me[0].width,me[0].height);for(let ce=0,Pe=me.length;ce<Pe;ce++)X=me[ce],v.format!==Vi?pe!==null?ue?Re&&t.compressedTexSubImage2D(n.TEXTURE_2D,ce,0,0,X.width,X.height,pe,X.data):t.compressedTexImage2D(n.TEXTURE_2D,ce,J,X.width,X.height,0,X.data):ke("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):ue?Re&&t.texSubImage2D(n.TEXTURE_2D,ce,0,0,X.width,X.height,pe,A,X.data):t.texImage2D(n.TEXTURE_2D,ce,J,X.width,X.height,0,pe,A,X.data)}else if(v.isDataArrayTexture)if(ue){if(fe&&t.texStorage3D(n.TEXTURE_2D_ARRAY,Ke,J,K.width,K.height,K.depth),Re)if(v.layerUpdates.size>0){let ce=a0(K.width,K.height,v.format,v.type);for(let Pe of v.layerUpdates){let Ye=K.data.subarray(Pe*ce/K.data.BYTES_PER_ELEMENT,(Pe+1)*ce/K.data.BYTES_PER_ELEMENT);t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,Pe,K.width,K.height,1,pe,A,Ye)}v.clearLayerUpdates()}else t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,K.width,K.height,K.depth,pe,A,K.data)}else t.texImage3D(n.TEXTURE_2D_ARRAY,0,J,K.width,K.height,K.depth,0,pe,A,K.data);else if(v.isData3DTexture)ue?(fe&&t.texStorage3D(n.TEXTURE_3D,Ke,J,K.width,K.height,K.depth),Re&&t.texSubImage3D(n.TEXTURE_3D,0,0,0,0,K.width,K.height,K.depth,pe,A,K.data)):t.texImage3D(n.TEXTURE_3D,0,J,K.width,K.height,K.depth,0,pe,A,K.data);else if(v.isFramebufferTexture){if(fe)if(ue)t.texStorage2D(n.TEXTURE_2D,Ke,J,K.width,K.height);else{let ce=K.width,Pe=K.height;for(let Ye=0;Ye<Ke;Ye++)t.texImage2D(n.TEXTURE_2D,Ye,J,ce,Pe,0,pe,A,null),ce>>=1,Pe>>=1}}else if(v.isHTMLTexture){if("texElementImage2D"in n){let ce=n.canvas;if(ce.hasAttribute("layoutsubtree")||ce.setAttribute("layoutsubtree","true"),K.parentNode!==ce){ce.appendChild(K),d.add(v),ce.onpaint=Pe=>{let Ye=Pe.changedElements;for(let xe of d)Ye.includes(xe.image)&&(xe.needsUpdate=!0)},ce.requestPaint();return}if(n.texElementImage2D.length===3)n.texElementImage2D(n.TEXTURE_2D,n.RGBA8,K);else{let Ye=n.RGBA,xe=n.RGBA,xt=n.UNSIGNED_BYTE;n.texElementImage2D(n.TEXTURE_2D,0,Ye,xe,xt,K)}n.texParameteri(n.TEXTURE_2D,n.TEXTURE_MIN_FILTER,n.LINEAR),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_S,n.CLAMP_TO_EDGE),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_T,n.CLAMP_TO_EDGE)}}else if(me.length>0){if(ue&&fe){let ce=Ue(me[0]);t.texStorage2D(n.TEXTURE_2D,Ke,J,ce.width,ce.height)}for(let ce=0,Pe=me.length;ce<Pe;ce++)X=me[ce],ue?Re&&t.texSubImage2D(n.TEXTURE_2D,ce,0,0,pe,A,X):t.texImage2D(n.TEXTURE_2D,ce,J,pe,A,X);v.generateMipmaps=!1}else if(ue){if(fe){let ce=Ue(K);t.texStorage2D(n.TEXTURE_2D,Ke,J,ce.width,ce.height)}Re&&t.texSubImage2D(n.TEXTURE_2D,0,0,0,pe,A,K)}else t.texImage2D(n.TEXTURE_2D,0,J,pe,A,K);I(v)&&v.mipmapsAutoUpdate===!0&&M(oe),ye.__version=de.version,v.onUpdate&&v.onUpdate(v)}b.__version=v.version}function Dt(b,v,V){if(v.image.length!==6)return;let oe=ze(b,v),Q=v.source;t.bindTexture(n.TEXTURE_CUBE_MAP,b.__webglTexture,n.TEXTURE0+V);let de=i.get(Q);if(Q.version!==de.__version||oe===!0){t.activeTexture(n.TEXTURE0+V);let ye=st.getPrimaries(st.workingColorSpace),Y=v.colorSpace===Rr?null:st.getPrimaries(v.colorSpace),K=v.colorSpace===Rr||ye===Y?n.NONE:n.BROWSER_DEFAULT_WEBGL;t.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,v.flipY),t.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,v.premultiplyAlpha),t.pixelStorei(n.UNPACK_ALIGNMENT,v.unpackAlignment),t.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,K);let pe=v.isCompressedTexture||v.image[0].isCompressedTexture,A=v.image[0]&&v.image[0].isDataTexture,J=[];for(let xe=0;xe<6;xe++)!pe&&!A?J[xe]=x(v.image[xe],!0,r.maxCubemapSize):J[xe]=A?v.image[xe].image:v.image[xe],J[xe]=Ne(v,J[xe]);let X=J[0],me=s.convert(v.format,v.colorSpace),ue=s.convert(v.type),fe=T(v.internalFormat,me,ue,v.normalized,v.colorSpace),Re=v.isVideoTexture!==!0,Ke=de.__version===void 0||oe===!0,ce=Q.dataReady,Pe=S(v,X);Oe(n.TEXTURE_CUBE_MAP,v);let Ye;if(v.isDepthTexture){if(fe=y(v.format===Ar,v.type),Ke)if(Re)t.texStorage2D(n.TEXTURE_CUBE_MAP,1,fe,X.width,X.height);else for(let xe=0;xe<6;xe++)t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,0,fe,X.width,X.height,0,me,ue,null)}else if(pe){Re&&Ke&&t.texStorage2D(n.TEXTURE_CUBE_MAP,Pe,fe,X.width,X.height);for(let xe=0;xe<6;xe++){Ye=J[xe].mipmaps;for(let xt=0;xt<Ye.length;xt++){let Jt=Ye[xt];v.format!==Vi?me!==null?Re?ce&&t.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt,0,0,Jt.width,Jt.height,me,Jt.data):t.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt,fe,Jt.width,Jt.height,0,Jt.data):ke("WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):Re?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt,0,0,Jt.width,Jt.height,me,ue,Jt.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt,fe,Jt.width,Jt.height,0,me,ue,Jt.data)}}}else{if(Ye=v.mipmaps,Re&&Ke){Ye.length>0&&Pe++;let xe=Ue(J[0]);t.texStorage2D(n.TEXTURE_CUBE_MAP,Pe,fe,xe.width,xe.height)}for(let xe=0;xe<6;xe++)if(A){Re?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,0,0,0,J[xe].width,J[xe].height,me,ue,J[xe].data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,0,fe,J[xe].width,J[xe].height,0,me,ue,J[xe].data);for(let xt=0;xt<Ye.length;xt++){let Nr=Ye[xt].image[xe].image;Re?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt+1,0,0,Nr.width,Nr.height,me,ue,Nr.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt+1,fe,Nr.width,Nr.height,0,me,ue,Nr.data)}}else{Re?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,0,0,0,me,ue,J[xe]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,0,fe,me,ue,J[xe]);for(let xt=0;xt<Ye.length;xt++){let Jt=Ye[xt];Re?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt+1,0,0,me,ue,Jt.image[xe]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+xe,xt+1,fe,me,ue,Jt.image[xe])}}}I(v)&&v.mipmapsAutoUpdate===!0&&M(n.TEXTURE_CUBE_MAP),de.__version=Q.version,v.onUpdate&&v.onUpdate(v)}b.__version=v.version}function ut(b,v,V,oe,Q,de){let ye=s.convert(V.format,V.colorSpace),Y=s.convert(V.type),K=T(V.internalFormat,ye,Y,V.normalized,V.colorSpace),pe=i.get(v),A=i.get(V);if(A.__renderTarget=v,!pe.__hasExternalTextures){let J=Math.max(1,v.width>>de),X=Math.max(1,v.height>>de);Q===n.TEXTURE_3D||Q===n.TEXTURE_2D_ARRAY?t.texImage3D(Q,de,K,J,X,v.depth,0,ye,Y,null):t.texImage2D(Q,de,K,J,X,0,ye,Y,null)}t.bindFramebuffer(n.FRAMEBUFFER,b),_e(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,oe,Q,A.__webglTexture,0,It(v)):(Q===n.TEXTURE_2D||Q>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&Q<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,oe,Q,A.__webglTexture,de),t.bindFramebuffer(n.FRAMEBUFFER,null)}function Kt(b,v,V){if(n.bindRenderbuffer(n.RENDERBUFFER,b),v.depthBuffer){let oe=v.depthTexture,Q=oe&&oe.isDepthTexture?oe.type:null,de=y(v.stencilBuffer,Q),ye=v.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;_e(v)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,It(v),de,v.width,v.height):V?n.renderbufferStorageMultisample(n.RENDERBUFFER,It(v),de,v.width,v.height):n.renderbufferStorage(n.RENDERBUFFER,de,v.width,v.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,ye,n.RENDERBUFFER,b)}else{let oe=v.textures;for(let Q=0;Q<oe.length;Q++){let de=oe[Q],ye=s.convert(de.format,de.colorSpace),Y=s.convert(de.type),K=T(de.internalFormat,ye,Y,de.normalized,de.colorSpace);_e(v)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,It(v),K,v.width,v.height):V?n.renderbufferStorageMultisample(n.RENDERBUFFER,It(v),K,v.width,v.height):n.renderbufferStorage(n.RENDERBUFFER,K,v.width,v.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function Et(b,v,V){let oe=v.isWebGLCubeRenderTarget===!0;if(t.bindFramebuffer(n.FRAMEBUFFER,b),!(v.depthTexture&&v.depthTexture.isDepthTexture))throw new Error("THREE.WebGLTextures: renderTarget.depthTexture must be an instance of THREE.DepthTexture.");let Q=i.get(v.depthTexture);Q.__renderTarget=v;let de=oe?v.depthTexture.image[0]:v.depthTexture.image;(!Q.__webglTexture||de.width!==v.width||de.height!==v.height)&&(de.width=v.width,de.height=v.height,v.depthTexture.needsUpdate=!0),oe?ne(v.depthTexture,0):te(v.depthTexture,0);let ye=Q.__webglTexture,Y=It(v),K=oe?n.TEXTURE_CUBE_MAP_POSITIVE_X+V:n.TEXTURE_2D,pe=v.depthTexture.format===Ar?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;if(v.depthTexture.format===Tr)_e(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,pe,K,ye,0,Y):n.framebufferTexture2D(n.FRAMEBUFFER,pe,K,ye,0);else if(v.depthTexture.format===Ar)_e(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,pe,K,ye,0,Y):n.framebufferTexture2D(n.FRAMEBUFFER,pe,K,ye,0);else throw new Error("THREE.WebGLTextures: Unknown depthTexture format.")}function Fn(b){let v=i.get(b),V=b.isWebGLCubeRenderTarget===!0;if(v.__boundDepthTexture!==b.depthTexture){let oe=b.depthTexture;if(v.__depthDisposeCallback&&v.__depthDisposeCallback(),oe){let Q=()=>{delete v.__boundDepthTexture,delete v.__depthDisposeCallback,oe.removeEventListener("dispose",Q)};oe.addEventListener("dispose",Q),v.__depthDisposeCallback=Q}v.__boundDepthTexture=oe}if(b.depthTexture&&!v.__autoAllocateDepthBuffer)if(V)for(let oe=0;oe<6;oe++)Et(v.__webglFramebuffer[oe],b,oe);else b.texture.mipmaps.length>0?Et(v.__webglFramebuffer[0],b,0):Et(v.__webglFramebuffer,b,0);else if(V){v.__webglDepthbuffer=[];for(let oe=0;oe<6;oe++)if(t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer[oe]),v.__webglDepthbuffer[oe]===void 0)v.__webglDepthbuffer[oe]=n.createRenderbuffer(),Kt(v.__webglDepthbuffer[oe],b,!1);else{let Q=b.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,de=v.__webglDepthbuffer[oe];n.bindRenderbuffer(n.RENDERBUFFER,de),n.framebufferRenderbuffer(n.FRAMEBUFFER,Q,n.RENDERBUFFER,de)}}else if(b.texture.mipmaps.length>0?t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer[0]):t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer),v.__webglDepthbuffer===void 0)v.__webglDepthbuffer=n.createRenderbuffer(),Kt(v.__webglDepthbuffer,b,!1);else{let Q=b.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,de=v.__webglDepthbuffer;n.bindRenderbuffer(n.RENDERBUFFER,de),n.framebufferRenderbuffer(n.FRAMEBUFFER,Q,n.RENDERBUFFER,de)}t.bindFramebuffer(n.FRAMEBUFFER,null)}function kn(b,v,V){let oe=i.get(b);v!==void 0&&ut(oe.__webglFramebuffer,b,b.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),V!==void 0&&Fn(b)}function Un(b){let v=b.texture,V=i.get(b),oe=i.get(v);b.addEventListener("dispose",U),k(b);let Q=b.textures,de=b.isWebGLCubeRenderTarget===!0,ye=Q.length>1;if(ye||(oe.__webglTexture===void 0&&(oe.__webglTexture=n.createTexture()),oe.__version=v.version,o.memory.textures++),de){V.__webglFramebuffer=[];for(let Y=0;Y<6;Y++)if(v.mipmaps.length>0){V.__webglFramebuffer[Y]=[];for(let K=0;K<v.mipmaps.length;K++)V.__webglFramebuffer[Y][K]=n.createFramebuffer()}else V.__webglFramebuffer[Y]=n.createFramebuffer()}else{if(v.mipmaps.length>0){V.__webglFramebuffer=[];for(let Y=0;Y<v.mipmaps.length;Y++)V.__webglFramebuffer[Y]=n.createFramebuffer()}else V.__webglFramebuffer=n.createFramebuffer();if(ye)for(let Y=0,K=Q.length;Y<K;Y++){let pe=i.get(Q[Y]);pe.__webglTexture===void 0&&(pe.__webglTexture=n.createTexture(),o.memory.textures++)}if(b.samples>0&&_e(b)===!1){V.__webglMultisampledFramebuffer=n.createFramebuffer(),V.__webglColorRenderbuffer=[],t.bindFramebuffer(n.FRAMEBUFFER,V.__webglMultisampledFramebuffer);for(let Y=0;Y<Q.length;Y++){let K=Q[Y];V.__webglColorRenderbuffer[Y]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,V.__webglColorRenderbuffer[Y]);let pe=s.convert(K.format,K.colorSpace),A=s.convert(K.type),J=T(K.internalFormat,pe,A,K.normalized,K.colorSpace,b.isXRRenderTarget===!0),X=It(b);n.renderbufferStorageMultisample(n.RENDERBUFFER,X,J,b.width,b.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+Y,n.RENDERBUFFER,V.__webglColorRenderbuffer[Y])}n.bindRenderbuffer(n.RENDERBUFFER,null),b.depthBuffer&&(V.__webglDepthRenderbuffer=n.createRenderbuffer(),Kt(V.__webglDepthRenderbuffer,b,!0)),t.bindFramebuffer(n.FRAMEBUFFER,null)}}if(de){t.bindTexture(n.TEXTURE_CUBE_MAP,oe.__webglTexture),Oe(n.TEXTURE_CUBE_MAP,v);for(let Y=0;Y<6;Y++)if(v.mipmaps.length>0)for(let K=0;K<v.mipmaps.length;K++)ut(V.__webglFramebuffer[Y][K],b,v,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+Y,K);else ut(V.__webglFramebuffer[Y],b,v,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+Y,0);I(v)?M(n.TEXTURE_CUBE_MAP):v.mipmaps.length>0&&n.texParameteri(n.TEXTURE_CUBE_MAP,n.TEXTURE_MAX_LEVEL,v.mipmaps.length-1),t.unbindTexture()}else if(ye){for(let Y=0,K=Q.length;Y<K;Y++){let pe=Q[Y],A=i.get(pe),J=n.TEXTURE_2D;(b.isWebGL3DRenderTarget||b.isWebGLArrayRenderTarget)&&(J=b.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),t.bindTexture(J,A.__webglTexture),Oe(J,pe),ut(V.__webglFramebuffer,b,pe,n.COLOR_ATTACHMENT0+Y,J,0),I(pe)&&M(J)}t.unbindTexture()}else{let Y=n.TEXTURE_2D;if((b.isWebGL3DRenderTarget||b.isWebGLArrayRenderTarget)&&(Y=b.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),t.bindTexture(Y,oe.__webglTexture),Oe(Y,v),v.mipmaps.length>0)for(let K=0;K<v.mipmaps.length;K++)ut(V.__webglFramebuffer[K],b,v,n.COLOR_ATTACHMENT0,Y,K);else ut(V.__webglFramebuffer,b,v,n.COLOR_ATTACHMENT0,Y,0);I(v)?M(Y):v.mipmaps.length>0&&n.texParameteri(Y,n.TEXTURE_MAX_LEVEL,v.mipmaps.length-1),t.unbindTexture()}b.depthBuffer&&Fn(b)}function O(b){let v=b.textures;for(let V=0,oe=v.length;V<oe;V++){let Q=v[V];if(I(Q)&&Q.mipmapsAutoUpdate===!0){let de=D(b),ye=i.get(Q).__webglTexture;t.bindTexture(de,ye),M(de),t.unbindTexture()}}}let Bn=[];function Tt(b){if(b.samples>0){if(_e(b)===!1){let v=b.textures,V=b.width,oe=b.height,Q=n.COLOR_BUFFER_BIT,de=b.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,ye=i.get(b),Y=v.length>1;if(Y)for(let pe=0;pe<v.length;pe++)t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.RENDERBUFFER,null),t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.TEXTURE_2D,null,0);t.bindFramebuffer(n.READ_FRAMEBUFFER,ye.__webglMultisampledFramebuffer),b.texture.mipmaps.length>0?t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ye.__webglFramebuffer[0]):t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ye.__webglFramebuffer);for(let pe=0;pe<v.length;pe++){if(b.resolveDepthBuffer&&(b.depthBuffer&&(Q|=n.DEPTH_BUFFER_BIT),b.stencilBuffer&&b.resolveStencilBuffer&&(Q|=n.STENCIL_BUFFER_BIT)),Y){n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,ye.__webglColorRenderbuffer[pe]);let A=i.get(v[pe]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,A,0)}n.blitFramebuffer(0,0,V,oe,0,0,V,oe,Q,n.NEAREST),c===!0&&(Bn.length=0,Bn.push(n.COLOR_ATTACHMENT0+pe),b.depthBuffer&&b.storeMultisampledDepthBuffer===!1&&Bn.push(de),n.invalidateFramebuffer(n.READ_FRAMEBUFFER,Bn))}if(t.bindFramebuffer(n.READ_FRAMEBUFFER,null),t.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),Y)for(let pe=0;pe<v.length;pe++){t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.RENDERBUFFER,ye.__webglColorRenderbuffer[pe]);let A=i.get(v[pe]).__webglTexture;t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.TEXTURE_2D,A,0)}t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ye.__webglMultisampledFramebuffer)}else if(b.depthBuffer&&b.storeMultisampledDepthBuffer===!1&&c){let v=b.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[v])}}}function It(b){return Math.min(r.maxSamples,b.samples)}function _e(b){let v=i.get(b);return b.samples>0&&e.has("WEBGL_multisampled_render_to_texture")===!0&&v.__useRenderToTexture!==!1}function Ut(b){let v=o.render.frame;u.get(b)!==v&&(u.set(b,v),b.update())}function Ne(b,v){let V=b.colorSpace,oe=b.format,Q=b.type;return b.isCompressedTexture===!0||b.isVideoTexture===!0||V!==hl&&V!==Rr&&(st.getTransfer(V)===_t?(oe!==Vi||Q!==Yn)&&ke("WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):He("WebGLTextures: Unsupported texture color space:",V)),v}function Ue(b){return typeof HTMLImageElement<"u"&&b instanceof HTMLImageElement?(l.width=b.naturalWidth||b.width,l.height=b.naturalHeight||b.height):typeof VideoFrame<"u"&&b instanceof VideoFrame?(l.width=b.displayWidth,l.height=b.displayHeight):(l.width=b.width,l.height=b.height),l}this.allocateTextureUnit=le,this.resetTextureUnits=C,this.getTextureUnits=w,this.setTextureUnits=ee,this.setTexture2D=te,this.setTexture2DArray=ie,this.setTexture3D=re,this.setTextureCube=ne,this.rebindTextures=kn,this.setupRenderTarget=Un,this.updateRenderTargetMipmap=O,this.updateMultisampleRenderTarget=Tt,this.setupDepthRenderbuffer=Fn,this.setupFrameBufferTexture=ut,this.useMultisampledRTT=_e,this.dispose=j}function _U(n,e){function t(i,r=Rr){let s,o=st.getTransfer(r);if(i===Yn)return n.UNSIGNED_BYTE;if(i===Ah)return n.UNSIGNED_SHORT_4_4_4_4;if(i===Rh)return n.UNSIGNED_SHORT_5_5_5_1;if(i===Wv)return n.UNSIGNED_INT_5_9_9_9_REV;if(i===$v)return n.UNSIGNED_INT_10F_11F_11F_REV;if(i===Gv)return n.BYTE;if(i===jv)return n.SHORT;if(i===Xa)return n.UNSIGNED_SHORT;if(i===Ih)return n.INT;if(i===Bi)return n.UNSIGNED_INT;if(i===_i)return n.FLOAT;if(i===Hi)return n.HALF_FLOAT;if(i===qv)return n.ALPHA;if(i===Xv)return n.RGB;if(i===Vi)return n.RGBA;if(i===Tr)return n.DEPTH_COMPONENT;if(i===Ar)return n.DEPTH_STENCIL;if(i===Nh)return n.RED;if(i===Ph)return n.RED_INTEGER;if(i===us)return n.RG;if(i===Oh)return n.RG_INTEGER;if(i===Lh)return n.RGBA_INTEGER;if(i===kl||i===Ul||i===Bl||i===Hl)if(o===_t)if(s=e.get("WEBGL_compressed_texture_s3tc_srgb"),s!==null){if(i===kl)return s.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(i===Ul)return s.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(i===Bl)return s.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(i===Hl)return s.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(s=e.get("WEBGL_compressed_texture_s3tc"),s!==null){if(i===kl)return s.COMPRESSED_RGB_S3TC_DXT1_EXT;if(i===Ul)return s.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(i===Bl)return s.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(i===Hl)return s.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(i===Fh||i===kh||i===Uh||i===Bh)if(s=e.get("WEBGL_compressed_texture_pvrtc"),s!==null){if(i===Fh)return s.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(i===kh)return s.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(i===Uh)return s.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(i===Bh)return s.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(i===Hh||i===Vh||i===zh||i===Gh||i===jh||i===Vl||i===Wh)if(s=e.get("WEBGL_compressed_texture_etc"),s!==null){if(i===Hh||i===Vh)return o===_t?s.COMPRESSED_SRGB8_ETC2:s.COMPRESSED_RGB8_ETC2;if(i===zh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:s.COMPRESSED_RGBA8_ETC2_EAC;if(i===Gh)return s.COMPRESSED_R11_EAC;if(i===jh)return s.COMPRESSED_SIGNED_R11_EAC;if(i===Vl)return s.COMPRESSED_RG11_EAC;if(i===Wh)return s.COMPRESSED_SIGNED_RG11_EAC}else return null;if(i===$h||i===qh||i===Xh||i===Yh||i===Zh||i===Kh||i===Jh||i===Qh||i===ep||i===tp||i===np||i===ip||i===rp||i===sp)if(s=e.get("WEBGL_compressed_texture_astc"),s!==null){if(i===$h)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:s.COMPRESSED_RGBA_ASTC_4x4_KHR;if(i===qh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:s.COMPRESSED_RGBA_ASTC_5x4_KHR;if(i===Xh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:s.COMPRESSED_RGBA_ASTC_5x5_KHR;if(i===Yh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:s.COMPRESSED_RGBA_ASTC_6x5_KHR;if(i===Zh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:s.COMPRESSED_RGBA_ASTC_6x6_KHR;if(i===Kh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:s.COMPRESSED_RGBA_ASTC_8x5_KHR;if(i===Jh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:s.COMPRESSED_RGBA_ASTC_8x6_KHR;if(i===Qh)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:s.COMPRESSED_RGBA_ASTC_8x8_KHR;if(i===ep)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:s.COMPRESSED_RGBA_ASTC_10x5_KHR;if(i===tp)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:s.COMPRESSED_RGBA_ASTC_10x6_KHR;if(i===np)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:s.COMPRESSED_RGBA_ASTC_10x8_KHR;if(i===ip)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:s.COMPRESSED_RGBA_ASTC_10x10_KHR;if(i===rp)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:s.COMPRESSED_RGBA_ASTC_12x10_KHR;if(i===sp)return o===_t?s.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:s.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(i===op||i===ap||i===cp)if(s=e.get("EXT_texture_compression_bptc"),s!==null){if(i===op)return o===_t?s.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:s.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(i===ap)return s.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(i===cp)return s.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(i===lp||i===up||i===zl||i===dp)if(s=e.get("EXT_texture_compression_rgtc"),s!==null){if(i===lp)return s.COMPRESSED_RED_RGTC1_EXT;if(i===up)return s.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(i===zl)return s.COMPRESSED_RED_GREEN_RGTC2_EXT;if(i===dp)return s.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return i===fo?n.UNSIGNED_INT_24_8:n[i]!==void 0?n[i]:null}return{convert:t}}var EU=`
void main() {

	gl_Position = vec4( position, 1.0 );

}`,xU=`
uniform sampler2DArray depthColor;
uniform float depthWidth;
uniform float depthHeight;

void main() {

	vec2 coord = vec2( gl_FragCoord.x / depthWidth, gl_FragCoord.y / depthHeight );

	if ( coord.x >= 1.0 ) {

		gl_FragDepth = texture( depthColor, vec3( coord.x - 1.0, coord.y, 1 ) ).r;

	} else {

		gl_FragDepth = texture( depthColor, vec3( coord.x, coord.y, 0 ) ).r;

	}

}`,g0=class{constructor(){this.texture=null,this.mesh=null,this.depthNear=0,this.depthFar=0}init(e,t){if(this.texture===null){let i=new Tl(e.texture);(e.depthNear!==t.depthNear||e.depthFar!==t.depthFar)&&(this.depthNear=e.depthNear,this.depthFar=e.depthFar),this.texture=i}}getMesh(e){if(this.texture!==null&&this.mesh===null){let t=e.cameras[0].viewport,i=new ir({vertexShader:EU,fragmentShader:xU,uniforms:{depthColor:{value:this.texture},depthWidth:{value:t.z},depthHeight:{value:t.w}}});this.mesh=new lt(new Xn(20,20),i)}return this.mesh}reset(){this.texture=null,this.mesh=null}getDepthTexture(){return this.texture}},y0=class extends tr{constructor(e,t){super();let i=this,r=null,s=1,o=null,a="local-floor",c=1,l=null,u=null,d=null,f=null,h=null,g=null,E=typeof XRWebGLBinding<"u",p=new g0,m={},x=t.getContextAttributes(),I=null,M=null,D=[],T=[],y=new tt,S=null,k=null,P=new bn;P.viewport=new Lt;let L=new bn;L.viewport=new Lt;let U=[P,L],$=new bh,N=null,j=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(H){let te=D[H];return te===void 0&&(te=new Ua,D[H]=te),te.getTargetRaySpace()},this.getControllerGrip=function(H){let te=D[H];return te===void 0&&(te=new Ua,D[H]=te),te.getGripSpace()},this.getHand=function(H){let te=D[H];return te===void 0&&(te=new Ua,D[H]=te),te.getHandSpace()};function Z(H){let te=T.indexOf(H.inputSource);if(te===-1)return;let ie=D[te];ie!==void 0&&(ie.update(H.inputSource,H.frame,l||o),ie.dispatchEvent({type:H.type,data:H.inputSource}))}function G(){r.removeEventListener("select",Z),r.removeEventListener("selectstart",Z),r.removeEventListener("selectend",Z),r.removeEventListener("squeeze",Z),r.removeEventListener("squeezestart",Z),r.removeEventListener("squeezeend",Z),r.removeEventListener("end",G),r.removeEventListener("inputsourceschange",se);for(let H=0;H<D.length;H++){let te=T[H];te!==null&&(T[H]=null,D[H].disconnect(te))}N=null,j=null,p.reset();for(let H in m)delete m[H];if(e.setRenderTarget(I),h=null,f=null,d=null,r=null,M=null,le.stop(),i.isPresenting=!1,e.setPixelRatio(S),e.setSize(y.width,y.height,!1),k!==null){let H=k.camera;H.fov=k.fov,H.zoom=k.zoom,H.updateProjectionMatrix(),k=null}i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(H){s=H,i.isPresenting===!0&&ke("WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(H){a=H,i.isPresenting===!0&&ke("WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return l||o},this.setReferenceSpace=function(H){l=H},this.getBaseLayer=function(){return f!==null?f:h},this.getBinding=function(){return d===null&&E&&(d=new XRWebGLBinding(r,t)),d},this.getFrame=function(){return g},this.getSession=function(){return r},this.setSession=async function(H){if(r=H,r!==null){if(I=e.getRenderTarget(),r.addEventListener("select",Z),r.addEventListener("selectstart",Z),r.addEventListener("selectend",Z),r.addEventListener("squeeze",Z),r.addEventListener("squeezestart",Z),r.addEventListener("squeezeend",Z),r.addEventListener("end",G),r.addEventListener("inputsourceschange",se),x.xrCompatible!==!0&&await t.makeXRCompatible(),S=e.getPixelRatio(),e.getSize(y),E&&"createProjectionLayer"in XRWebGLBinding.prototype){let ie=null,re=null,ne=null;x.depth&&(ne=x.stencil?t.DEPTH24_STENCIL8:t.DEPTH_COMPONENT24,ie=x.stencil?Ar:Tr,re=x.stencil?fo:Bi);let be={colorFormat:t.RGBA8,depthFormat:ne,scaleFactor:s};d=this.getBinding(),f=d.createProjectionLayer(be),r.updateRenderState({layers:[f]}),e.setPixelRatio(1),e.setSize(f.textureWidth,f.textureHeight,!1),M=new ii(f.textureWidth,f.textureHeight,{format:Vi,type:Yn,depthTexture:new Dr(f.textureWidth,f.textureHeight,re,void 0,void 0,void 0,void 0,void 0,void 0,ie),stencilBuffer:x.stencil,colorSpace:e.outputColorSpace,samples:x.antialias?4:0,resolveDepthBuffer:f.ignoreDepthValues===!1,resolveStencilBuffer:f.ignoreDepthValues===!1,storeMultisampledDepthBuffer:f.ignoreDepthValues===!1,storeMultisampledStencilBuffer:f.ignoreDepthValues===!1})}else{let ie={antialias:x.antialias,alpha:!0,depth:x.depth,stencil:x.stencil,framebufferScaleFactor:s};h=new XRWebGLLayer(r,t,ie),r.updateRenderState({baseLayer:h}),e.setPixelRatio(1),e.setSize(h.framebufferWidth,h.framebufferHeight,!1),M=new ii(h.framebufferWidth,h.framebufferHeight,{format:Vi,type:Yn,colorSpace:e.outputColorSpace,stencilBuffer:x.stencil,resolveDepthBuffer:h.ignoreDepthValues===!1,resolveStencilBuffer:h.ignoreDepthValues===!1,storeMultisampledDepthBuffer:h.ignoreDepthValues===!1,storeMultisampledStencilBuffer:h.ignoreDepthValues===!1})}M.isXRRenderTarget=!0,this.setFoveation(c),l=null,o=await r.requestReferenceSpace(a),le.setContext(r),le.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}},this.getEnvironmentBlendMode=function(){if(r!==null)return r.environmentBlendMode},this.getDepthTexture=function(){return p.getDepthTexture()};function se(H){for(let te=0;te<H.removed.length;te++){let ie=H.removed[te],re=T.indexOf(ie);re>=0&&(T[re]=null,D[re].disconnect(ie))}for(let te=0;te<H.added.length;te++){let ie=H.added[te],re=T.indexOf(ie);if(re===-1){for(let be=0;be<D.length;be++)if(be>=T.length){T.push(ie),re=be;break}else if(T[be]===null){T[be]=ie,re=be;break}if(re===-1)break}let ne=D[re];ne&&ne.connect(ie)}}function q(H,te){te===null?H.matrixWorld.copy(H.matrix):H.matrixWorld.multiplyMatrices(te.matrixWorld,H.matrix),H.matrixWorldInverse.copy(H.matrixWorld).invert()}this.updateCamera=function(H){if(r===null)return;let te=H.near,ie=H.far;p.texture!==null&&(p.depthNear>0&&(te=p.depthNear),p.depthFar>0&&(ie=p.depthFar)),$.near=L.near=P.near=te,$.far=L.far=P.far=ie,(N!==$.near||j!==$.far)&&(r.updateRenderState({depthNear:$.near,depthFar:$.far}),N=$.near,j=$.far),$.layers.mask=H.layers.mask|6,P.layers.mask=$.layers.mask&-5,L.layers.mask=$.layers.mask&-3;let re=H.parent,ne=$.cameras;q($,re);for(let be=0;be<ne.length;be++)q(ne[be],re);$.projectionMatrix.copy(P.projectionMatrix),$.projectionMatrixInverse.copy(P.projectionMatrixInverse),k===null&&H.isPerspectiveCamera&&(k={camera:H,fov:H.fov,zoom:H.zoom}),C(H,$,re)};function C(H,te,ie){ie===null?H.matrix.copy(te.matrixWorld):(H.matrix.copy(ie.matrixWorld),H.matrix.invert(),H.matrix.multiply(te.matrixWorld)),H.matrix.decompose(H.position,H.quaternion,H.scale),H.updateMatrixWorld(!0),H.projectionMatrix.copy(te.projectionMatrix),H.projectionMatrixInverse.copy(te.projectionMatrixInverse),H.isPerspectiveCamera&&(H.fov=Fa*2*Math.atan(1/H.projectionMatrix.elements[5]),H.zoom=1)}this.getCamera=function(){return $},this.getFoveation=function(){if(!(f===null&&h===null))return c},this.setFoveation=function(H){c=H,f!==null&&(f.fixedFoveation=H),h!==null&&h.fixedFoveation!==void 0&&(h.fixedFoveation=H)},this.hasDepthSensing=function(){return p.texture!==null},this.getDepthSensingMesh=function(){return p.getMesh($)},this.getCameraTexture=function(H){return m[H]};let w=null;function ee(H,te){if(u=te.getViewerPose(l||o),g=te,u!==null){let ie=u.views;h!==null&&(e.setRenderTargetFramebuffer(M,h.framebuffer),e.setRenderTarget(M));let re=!1;ie.length!==$.cameras.length&&($.cameras.length=0,re=!0);for(let Ee=0;Ee<ie.length;Ee++){let Oe=ie[Ee],ze=null;if(h!==null)ze=h.getViewport(Oe);else{let ft=d.getViewSubImage(f,Oe);ze=ft.viewport,Ee===0&&(e.setRenderTargetTextures(M,ft.colorTexture,ft.depthStencilTexture),e.setRenderTarget(M))}let we=U[Ee];we===void 0&&(we=new bn,we.layers.enable(Ee),we.viewport=new Lt,U[Ee]=we),we.matrix.fromArray(Oe.transform.matrix),we.matrix.decompose(we.position,we.quaternion,we.scale),we.projectionMatrix.fromArray(Oe.projectionMatrix),we.projectionMatrixInverse.copy(we.projectionMatrix).invert(),we.viewport.set(ze.x,ze.y,ze.width,ze.height),Ee===0&&($.matrix.copy(we.matrix),$.matrix.decompose($.position,$.quaternion,$.scale)),re===!0&&$.cameras.push(we)}let ne=r.enabledFeatures;if(ne&&ne.includes("depth-sensing")&&r.depthUsage=="gpu-optimized"&&E){d=i.getBinding();let Ee=d.getDepthInformation(ie[0]);Ee&&Ee.isValid&&Ee.texture&&p.init(Ee,r.renderState)}if(ne&&ne.includes("camera-access")&&E){e.state.unbindTexture(),d=i.getBinding();for(let Ee=0;Ee<ie.length;Ee++){let Oe=ie[Ee].camera;if(Oe){let ze=m[Oe];ze||(ze=new Tl,m[Oe]=ze);let we=d.getCameraImage(Oe);ze.sourceTexture=we}}}}for(let ie=0;ie<D.length;ie++){let re=T[ie],ne=D[ie];re!==null&&ne!==void 0&&ne.update(re,te,l||o)}w&&w(H,te),te.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:te}),g=null}let le=new jw;le.setAnimationLoop(ee),this.setAnimationLoop=function(H){w=H},this.dispose=function(){}}},SU=new wt,eT=new Ve;eT.set(-1,0,0,0,1,0,0,0,1);function MU(n,e){function t(p,m){p.matrixAutoUpdate===!0&&p.updateMatrix(),m.value.copy(p.matrix)}function i(p,m){m.color.getRGB(p.fogColor.value,r0(n)),m.isFog?(p.fogNear.value=m.near,p.fogFar.value=m.far):m.isFogExp2&&(p.fogDensity.value=m.density)}function r(p,m,x,I,M){m.isNodeMaterial?m.uniformsNeedUpdate=!1:m.isMeshBasicMaterial?s(p,m):m.isMeshLambertMaterial?(s(p,m),m.envMap&&(p.envMapIntensity.value=m.envMapIntensity)):m.isMeshToonMaterial?(s(p,m),d(p,m)):m.isMeshPhongMaterial?(s(p,m),u(p,m),m.envMap&&(p.envMapIntensity.value=m.envMapIntensity)):m.isMeshStandardMaterial?(s(p,m),f(p,m),m.isMeshPhysicalMaterial&&h(p,m,M)):m.isMeshMatcapMaterial?(s(p,m),g(p,m)):m.isMeshDepthMaterial?s(p,m):m.isMeshDistanceMaterial?(s(p,m),E(p,m)):m.isMeshNormalMaterial?s(p,m):m.isLineBasicMaterial?(o(p,m),m.isLineDashedMaterial&&a(p,m)):m.isPointsMaterial?c(p,m,x,I):m.isSpriteMaterial?l(p,m):m.isShadowMaterial?(p.color.value.copy(m.color),p.opacity.value=m.opacity):m.isShaderMaterial&&(m.uniformsNeedUpdate=!1)}function s(p,m){p.opacity.value=m.opacity,m.color&&p.diffuse.value.copy(m.color),m.emissive&&p.emissive.value.copy(m.emissive).multiplyScalar(m.emissiveIntensity),m.map&&(p.map.value=m.map,t(m.map,p.mapTransform)),m.alphaMap&&(p.alphaMap.value=m.alphaMap,t(m.alphaMap,p.alphaMapTransform)),m.bumpMap&&(p.bumpMap.value=m.bumpMap,t(m.bumpMap,p.bumpMapTransform),p.bumpScale.value=m.bumpScale,m.side===gn&&(p.bumpScale.value*=-1)),m.normalMap&&(p.normalMap.value=m.normalMap,t(m.normalMap,p.normalMapTransform),p.normalScale.value.copy(m.normalScale),m.side===gn&&p.normalScale.value.negate()),m.displacementMap&&(p.displacementMap.value=m.displacementMap,t(m.displacementMap,p.displacementMapTransform),p.displacementScale.value=m.displacementScale,p.displacementBias.value=m.displacementBias),m.emissiveMap&&(p.emissiveMap.value=m.emissiveMap,t(m.emissiveMap,p.emissiveMapTransform)),m.specularMap&&(p.specularMap.value=m.specularMap,t(m.specularMap,p.specularMapTransform)),m.alphaTest>0&&(p.alphaTest.value=m.alphaTest);let x=e.get(m),I=x.envMap,M=x.envMapRotation;I&&(p.envMap.value=I,p.envMapRotation.value.setFromMatrix4(SU.makeRotationFromEuler(M)).transpose(),I.isCubeTexture&&I.isRenderTargetTexture===!1&&p.envMapRotation.value.premultiply(eT),p.reflectivity.value=m.reflectivity,p.ior.value=m.ior,p.refractionRatio.value=m.refractionRatio),m.lightMap&&(p.lightMap.value=m.lightMap,p.lightMapIntensity.value=m.lightMapIntensity,t(m.lightMap,p.lightMapTransform)),m.aoMap&&(p.aoMap.value=m.aoMap,p.aoMapIntensity.value=m.aoMapIntensity,t(m.aoMap,p.aoMapTransform))}function o(p,m){p.diffuse.value.copy(m.color),p.opacity.value=m.opacity,m.map&&(p.map.value=m.map,t(m.map,p.mapTransform))}function a(p,m){p.dashSize.value=m.dashSize,p.totalSize.value=m.dashSize+m.gapSize,p.scale.value=m.scale}function c(p,m,x,I){p.diffuse.value.copy(m.color),p.opacity.value=m.opacity,p.size.value=m.size*x,p.scale.value=I*.5,m.map&&(p.map.value=m.map,t(m.map,p.uvTransform)),m.alphaMap&&(p.alphaMap.value=m.alphaMap,t(m.alphaMap,p.alphaMapTransform)),m.alphaTest>0&&(p.alphaTest.value=m.alphaTest)}function l(p,m){p.diffuse.value.copy(m.color),p.opacity.value=m.opacity,p.rotation.value=m.rotation,m.map&&(p.map.value=m.map,t(m.map,p.mapTransform)),m.alphaMap&&(p.alphaMap.value=m.alphaMap,t(m.alphaMap,p.alphaMapTransform)),m.alphaTest>0&&(p.alphaTest.value=m.alphaTest)}function u(p,m){p.specular.value.copy(m.specular),p.shininess.value=Math.max(m.shininess,1e-4)}function d(p,m){m.gradientMap&&(p.gradientMap.value=m.gradientMap)}function f(p,m){p.metalness.value=m.metalness,m.metalnessMap&&(p.metalnessMap.value=m.metalnessMap,t(m.metalnessMap,p.metalnessMapTransform)),p.roughness.value=m.roughness,m.roughnessMap&&(p.roughnessMap.value=m.roughnessMap,t(m.roughnessMap,p.roughnessMapTransform)),m.envMap&&(p.envMapIntensity.value=m.envMapIntensity)}function h(p,m,x){p.ior.value=m.ior,m.diffuseRoughness>0&&(p.diffuseRoughness.value=m.diffuseRoughness,m.diffuseRoughnessMap&&(p.diffuseRoughnessMap.value=m.diffuseRoughnessMap,t(m.diffuseRoughnessMap,p.diffuseRoughnessMapTransform))),m.sheen>0&&(p.sheenColor.value.copy(m.sheenColor).multiplyScalar(m.sheen),p.sheenRoughness.value=m.sheenRoughness,m.sheenColorMap&&(p.sheenColorMap.value=m.sheenColorMap,t(m.sheenColorMap,p.sheenColorMapTransform)),m.sheenRoughnessMap&&(p.sheenRoughnessMap.value=m.sheenRoughnessMap,t(m.sheenRoughnessMap,p.sheenRoughnessMapTransform))),m.clearcoat>0&&(p.clearcoat.value=m.clearcoat,p.clearcoatRoughness.value=m.clearcoatRoughness,m.clearcoatMap&&(p.clearcoatMap.value=m.clearcoatMap,t(m.clearcoatMap,p.clearcoatMapTransform)),m.clearcoatRoughnessMap&&(p.clearcoatRoughnessMap.value=m.clearcoatRoughnessMap,t(m.clearcoatRoughnessMap,p.clearcoatRoughnessMapTransform)),m.clearcoatNormalMap&&(p.clearcoatNormalMap.value=m.clearcoatNormalMap,t(m.clearcoatNormalMap,p.clearcoatNormalMapTransform),p.clearcoatNormalScale.value.copy(m.clearcoatNormalScale),m.side===gn&&p.clearcoatNormalScale.value.negate())),m.dispersion>0&&(p.dispersion.value=m.dispersion),m.retroreflectivity>0&&(p.retroreflectivity.value=m.retroreflectivity),m.iridescence>0&&(p.iridescence.value=m.iridescence,p.iridescenceIOR.value=m.iridescenceIOR,p.iridescenceThicknessMinimum.value=m.iridescenceThicknessMinimum,p.iridescenceThicknessMaximum.value=m.iridescenceThicknessMaximum,m.iridescenceMap&&(p.iridescenceMap.value=m.iridescenceMap,t(m.iridescenceMap,p.iridescenceMapTransform)),m.iridescenceThicknessMap&&(p.iridescenceThicknessMap.value=m.iridescenceThicknessMap,t(m.iridescenceThicknessMap,p.iridescenceThicknessMapTransform))),m.transmission>0&&(p.transmission.value=m.transmission,p.transmissionSamplerMap.value=x.texture,p.transmissionSamplerSize.value.set(x.width,x.height),m.transmissionMap&&(p.transmissionMap.value=m.transmissionMap,t(m.transmissionMap,p.transmissionMapTransform)),p.thickness.value=m.thickness,m.thicknessMap&&(p.thicknessMap.value=m.thicknessMap,t(m.thicknessMap,p.thicknessMapTransform)),p.attenuationDistance.value=m.attenuationDistance,p.attenuationColor.value.copy(m.attenuationColor)),m.anisotropy>0&&(p.anisotropyVector.value.set(m.anisotropy*Math.cos(m.anisotropyRotation),m.anisotropy*Math.sin(m.anisotropyRotation)),m.anisotropyMap&&(p.anisotropyMap.value=m.anisotropyMap,t(m.anisotropyMap,p.anisotropyMapTransform))),p.specularIntensity.value=m.specularIntensity,p.specularColor.value.copy(m.specularColor),m.specularColorMap&&(p.specularColorMap.value=m.specularColorMap,t(m.specularColorMap,p.specularColorMapTransform)),m.specularIntensityMap&&(p.specularIntensityMap.value=m.specularIntensityMap,t(m.specularIntensityMap,p.specularIntensityMapTransform))}function g(p,m){m.matcap&&(p.matcap.value=m.matcap)}function E(p,m){let x=e.get(m).light;p.referencePosition.value.setFromMatrixPosition(x.matrixWorld),p.nearDistance.value=x.shadow.camera.near,p.farDistance.value=x.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:r}}function bU(n,e,t,i){let r={},s={};function o(x,I){let M=I.program;i.uniformBlockBinding(x,M,r[x.id])}function a(x,I){let M=r[x.id];M===void 0&&(g(x),M=c(x),r[x.id]=M,x.addEventListener("dispose",p));let D=I.program;i.updateUBOMapping(x,D);let T=e.render.frame;s[x.id]!==T&&(l(x),s[x.id]=T)}function c(x){let I=n.createBuffer(),M=x.__size,D=x.usage;return n.bindBuffer(n.UNIFORM_BUFFER,I),n.bufferData(n.UNIFORM_BUFFER,M,D),n.bindBuffer(n.UNIFORM_BUFFER,null),I}function l(x){let I=r[x.id],M=x.uniforms,D=x.__cache;n.bindBuffer(n.UNIFORM_BUFFER,I);for(let T=0,y=M.length;T<y;T++){let S=M[T];if(Array.isArray(S))for(let k=0,P=S.length;k<P;k++)u(S[k],T,k,D);else u(S,T,0,D)}n.bindBuffer(n.UNIFORM_BUFFER,null)}function u(x,I,M,D){if(f(x,I,M,D)===!0){let T=x.__offset,y=x.value;if(Array.isArray(y)){let S=0;for(let k=0;k<y.length;k++){let P=y[k],L=E(P,!0);d(P,x.__data,S),S+=L.storage/Float32Array.BYTES_PER_ELEMENT}}else d(y,x.__data,0);n.bufferSubData(n.UNIFORM_BUFFER,T,x.__data)}}function d(x,I,M){typeof x=="number"||typeof x=="boolean"?I[M]=x:x.isMatrix3?(I[M]=x.elements[0],I[M+1]=x.elements[1],I[M+2]=x.elements[2],I[M+3]=0,I[M+4]=x.elements[3],I[M+5]=x.elements[4],I[M+6]=x.elements[5],I[M+7]=0,I[M+8]=x.elements[6],I[M+9]=x.elements[7],I[M+10]=x.elements[8],I[M+11]=0):ArrayBuffer.isView(x)?I.set(x.subarray(0,I.length-M),M):x.toArray(I,M)}function f(x,I,M,D){let T=x.value,y=I+"_"+M;if(Array.isArray(T)){D[y]===void 0&&(D[y]=[]);let S=D[y],k=!1;for(let P=0;P<T.length;P++)h(T[P],S,P)===!0&&(k=!0);return k}return h(T,D,y)}function h(x,I,M){if(I[M]===void 0)return typeof x=="number"||typeof x=="boolean"?I[M]=x:ArrayBuffer.isView(x)?I[M]=x.slice():I[M]=x.clone(),!0;{let D=I[M];if(typeof x=="number"||typeof x=="boolean"){if(D!==x)return I[M]=x,!0}else{if(ArrayBuffer.isView(x))return!0;if(D.equals(x)===!1)return D.copy(x),!0}}return!1}function g(x){let I=x.uniforms,M=0,D=16;for(let y=0,S=I.length;y<S;y++){let k=Array.isArray(I[y])?I[y]:[I[y]];for(let P=0,L=k.length;P<L;P++){let U=k[P],$=Array.isArray(U.value)?U.value:[U.value],N=Array.isArray(I[y])||Array.isArray(U.value),j=M;for(let G=0,se=$.length;G<se;G++){let q=$[G],C=E(q,N),w=M%D,ee=w%C.boundary,le=w+ee;M+=ee,le!==0&&D-le<C.storage&&(M+=D-le),G===0&&(j=M),M+=C.storage}let Z=U.type==="int"?Int32Array:U.type==="uint"?Uint32Array:Float32Array;U.__data=new Z((M-j)/Float32Array.BYTES_PER_ELEMENT),U.__offset=j}}let T=M%D;return T>0&&(M+=D-T),x.__size=M,x.__cache={},this}function E(x,I){let M={boundary:0,storage:0};return typeof x=="number"||typeof x=="boolean"?(M.boundary=4,M.storage=4):x.isVector2?(M.boundary=8,M.storage=8):x.isVector3||x.isColor?(M.boundary=16,M.storage=12):x.isVector4?(M.boundary=16,M.storage=16):x.isMatrix3?(M.boundary=16,M.storage=48):x.isMatrix4?(M.boundary=16,M.storage=64):x.isTexture?ke("WebGLRenderer: Texture samplers can not be part of an uniforms group."):ArrayBuffer.isView(x)?(M.boundary=16,M.storage=x.byteLength):ke("WebGLRenderer: Unsupported uniform value type.",x),I===!0&&(M.boundary=16,M.storage=Math.ceil(M.storage/16)*16),M}function p(x){let I=x.target;I.removeEventListener("dispose",p),n.deleteBuffer(r[I.id]),delete r[I.id],delete s[I.id]}function m(){for(let x in r)n.deleteBuffer(r[x]);r={},s={}}return{bind:o,update:a,dispose:m}}var wU=new Uint16Array([12469,15057,12620,14925,13266,14620,13807,14376,14323,13990,14545,13625,14713,13328,14840,12882,14931,12528,14996,12233,15039,11829,15066,11525,15080,11295,15085,10976,15082,10705,15073,10495,13880,14564,13898,14542,13977,14430,14158,14124,14393,13732,14556,13410,14702,12996,14814,12596,14891,12291,14937,11834,14957,11489,14958,11194,14943,10803,14921,10506,14893,10278,14858,9960,14484,14039,14487,14025,14499,13941,14524,13740,14574,13468,14654,13106,14743,12678,14818,12344,14867,11893,14889,11509,14893,11180,14881,10751,14852,10428,14812,10128,14765,9754,14712,9466,14764,13480,14764,13475,14766,13440,14766,13347,14769,13070,14786,12713,14816,12387,14844,11957,14860,11549,14868,11215,14855,10751,14825,10403,14782,10044,14729,9651,14666,9352,14599,9029,14967,12835,14966,12831,14963,12804,14954,12723,14936,12564,14917,12347,14900,11958,14886,11569,14878,11247,14859,10765,14828,10401,14784,10011,14727,9600,14660,9289,14586,8893,14508,8533,15111,12234,15110,12234,15104,12216,15092,12156,15067,12010,15028,11776,14981,11500,14942,11205,14902,10752,14861,10393,14812,9991,14752,9570,14682,9252,14603,8808,14519,8445,14431,8145,15209,11449,15208,11451,15202,11451,15190,11438,15163,11384,15117,11274,15055,10979,14994,10648,14932,10343,14871,9936,14803,9532,14729,9218,14645,8742,14556,8381,14461,8020,14365,7603,15273,10603,15272,10607,15267,10619,15256,10631,15231,10614,15182,10535,15118,10389,15042,10167,14963,9787,14883,9447,14800,9115,14710,8665,14615,8318,14514,7911,14411,7507,14279,7198,15314,9675,15313,9683,15309,9712,15298,9759,15277,9797,15229,9773,15166,9668,15084,9487,14995,9274,14898,8910,14800,8539,14697,8234,14590,7790,14479,7409,14367,7067,14178,6621,15337,8619,15337,8631,15333,8677,15325,8769,15305,8871,15264,8940,15202,8909,15119,8775,15022,8565,14916,8328,14804,8009,14688,7614,14569,7287,14448,6888,14321,6483,14088,6171,15350,7402,15350,7419,15347,7480,15340,7613,15322,7804,15287,7973,15229,8057,15148,8012,15046,7846,14933,7611,14810,7357,14682,7069,14552,6656,14421,6316,14251,5948,14007,5528,15356,5942,15356,5977,15353,6119,15348,6294,15332,6551,15302,6824,15249,7044,15171,7122,15070,7050,14949,6861,14818,6611,14679,6349,14538,6067,14398,5651,14189,5311,13935,4958,15359,4123,15359,4153,15356,4296,15353,4646,15338,5160,15311,5508,15263,5829,15188,6042,15088,6094,14966,6001,14826,5796,14678,5543,14527,5287,14377,4985,14133,4586,13869,4257,15360,1563,15360,1642,15358,2076,15354,2636,15341,3350,15317,4019,15273,4429,15203,4732,15105,4911,14981,4932,14836,4818,14679,4621,14517,4386,14359,4156,14083,3795,13808,3437,15360,122,15360,137,15358,285,15355,636,15344,1274,15322,2177,15281,2765,15215,3223,15120,3451,14995,3569,14846,3567,14681,3466,14511,3305,14344,3121,14037,2800,13753,2467,15360,0,15360,1,15359,21,15355,89,15346,253,15325,479,15287,796,15225,1148,15133,1492,15008,1749,14856,1882,14685,1886,14506,1783,14324,1608,13996,1398,13702,1183]),sr=null;function TU(){return sr===null&&(sr=new xl(wU,16,16,us,Hi),sr.name="DFG_LUT",sr.minFilter=On,sr.magFilter=On,sr.wrapS=er,sr.wrapT=er,sr.generateMipmaps=!1,sr.needsUpdate=!0),sr}var pp=class{constructor(e={}){let{canvas:t=hw(),context:i=null,depth:r=!0,stencil:s=!1,alpha:o=!1,antialias:a=!1,premultipliedAlpha:c=!0,preserveDrawingBuffer:l=!1,powerPreference:u="default",failIfMajorPerformanceCaveat:d=!1,reversedDepthBuffer:f=!1,outputBufferType:h=Yn}=e;this.isWebGLRenderer=!0;let g;if(i!==null){if(typeof WebGLRenderingContext<"u"&&i instanceof WebGLRenderingContext)throw new Error("THREE.WebGLRenderer: WebGL 1 is not supported since r163.");g=i.getContextAttributes().alpha}else g=o;let E=h,p=new Set([Lh,Oh,Ph]),m=new Set([Yn,Bi,Xa,fo,Ah,Rh]),x=new Uint32Array(4),I=new Int32Array(4),M={textures:[],min:[],max:[],resolution:[]},D=null,T=null,y=[],S=[],k=null;this.domElement=t,this.debug={checkShaderErrors:!0,diagnostics:{keywords:!1},onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this.toneMapping=rr,this.toneMappingExposure=1,this.transmissionResolutionScale=1;let P=this,L=!1,U=null,$=null,N=null,j=null;this._outputColorSpace=sn;let Z=0,G=0,se=null,q=-1,C=null,w=new Lt,ee=new Lt,le=null,H=new Xe(0),te=0,ie=t.width,re=t.height,ne=1,be=null,$e=null,Ee=new Lt(0,0,ie,re),Oe=new Lt(0,0,ie,re),ze=!1,we=new is,ft=new uh,ht=!1,Dt=!1,ut=new wt,Kt=new F,Et=new Lt,Fn={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0},kn=!1;function Un(){return se===null?ne:1}let O=i;function Bn(_,R){return t.getContext(_,R)}let Tt,It,_e,Ut,Ne,Ue,b,v,V,oe,Q,de,ye,Y,K,pe,A,J,X,me,ue,fe,Re;try{let _={alpha:!0,depth:r,stencil:s,antialias:a,premultipliedAlpha:c,preserveDrawingBuffer:l,powerPreference:u,failIfMajorPerformanceCaveat:d};if("setAttribute"in t&&t.setAttribute("data-engine",`three.js r${"187"}`),t.addEventListener("webglcontextlost",Pe,!1),t.addEventListener("webglcontextrestored",Ye,!1),t.addEventListener("webglcontextcreationerror",xe,!1),O===null){let R="webgl2";if(O=Bn(R,_),O===null)throw Bn(R)?new Error("THREE.WebGLRenderer: Error creating WebGL context with your selected attributes."):new Error("THREE.WebGLRenderer: Error creating WebGL context.")}Ke()}catch(_){throw t.removeEventListener("webglcontextlost",Pe,!1),t.removeEventListener("webglcontextrestored",Ye,!1),t.removeEventListener("webglcontextcreationerror",xe,!1),He("WebGLRenderer: "+_.message),_}function Ke(){Tt=new k2(O),Tt.init(),ue=new _U(O,Tt),It=new T2(O,Tt,e,ue),_e=new yU(O,Tt),It.reversedDepthBuffer&&f&&_e.buffers.depth.setReversed(!0),$=O.createFramebuffer(),N=O.createFramebuffer(),j=O.createFramebuffer(),Ut=new H2(O),Ne=new iU,Ue=new vU(O,Tt,_e,Ne,It,ue,Ut),b=new F2(P),v=new zO(O),fe=new b2(O,v),V=new U2(O,v,Ut,fe),oe=new z2(O,V,v,fe,Ut),J=new V2(O,It,Ue),K=new C2(Ne),Q=new nU(P,b,Tt,It,fe,K),de=new MU(P,Ne),ye=new sU,Y=new dU(Tt),A=new M2(P,b,_e,oe,g,c),pe=new gU(P,oe,It),Re=new bU(O,Ut,It,_e),X=new w2(O,Tt,Ut),me=new B2(O,Tt,Ut),Ut.programs=Q.programs,P.capabilities=It,P.extensions=Tt,P.properties=Ne,P.renderLists=ye,P.shadowMap=pe,P.state=_e,P.info=Ut}E!==Yn&&(k=new j2(E,t.width,t.height,a,r,s));let ce=new y0(P,O);this.xr=ce,this.getContext=function(){return O},this.getContextAttributes=function(){return O.getContextAttributes()},this.forceContextLoss=function(){let _=Tt.get("WEBGL_lose_context");_&&_.loseContext()},this.forceContextRestore=function(){let _=Tt.get("WEBGL_lose_context");_&&_.restoreContext()},this.getPixelRatio=function(){return ne},this.setPixelRatio=function(_){_!==void 0&&(ne=_,this.setSize(ie,re,!1))},this.getSize=function(_){return _.set(ie,re)},this.setSize=function(_,R,W=!0){if(ce.isPresenting){ke("WebGLRenderer: Can't change size while VR device is presenting.");return}ie=_,re=R,t.width=Math.floor(_*ne),t.height=Math.floor(R*ne),W===!0&&(t.style.width=_+"px",t.style.height=R+"px"),k!==null&&k.setSize(t.width,t.height),this.setViewport(0,0,_,R)},this.getDrawingBufferSize=function(_){return _.set(ie*ne,re*ne).floor()},this.setDrawingBufferSize=function(_,R,W){ie=_,re=R,ne=W,t.width=Math.floor(_*W),t.height=Math.floor(R*W),this.setViewport(0,0,_,R)},this.setEffects=function(_){if(E===Yn){He("WebGLRenderer: setEffects() requires outputBufferType set to HalfFloatType or FloatType.");return}if(_){for(let R=0;R<_.length;R++)if(_[R].isOutputPass===!0){ke("WebGLRenderer: OutputPass is not needed in setEffects(). Tone mapping and color space conversion are applied automatically.");break}}k.setEffects(_||[])},this.getCurrentViewport=function(_){return _.copy(w)},this.getViewport=function(_){return _.copy(Ee)},this.setViewport=function(_,R,W,B){_.isVector4?Ee.set(_.x,_.y,_.z,_.w):Ee.set(_,R,W,B),_e.viewport(w.copy(Ee).multiplyScalar(Un()).round())},this.getScissor=function(_){return _.copy(Oe)},this.setScissor=function(_,R,W,B){_.isVector4?Oe.set(_.x,_.y,_.z,_.w):Oe.set(_,R,W,B),_e.scissor(ee.copy(Oe).multiplyScalar(Un()).round())},this.getScissorTest=function(){return ze},this.setScissorTest=function(_){_e.setScissorTest(ze=_)},this.setOpaqueSort=function(_){be=_},this.setTransparentSort=function(_){$e=_},this.getClearColor=function(_){return _.copy(A.getClearColor())},this.setClearColor=function(){A.setClearColor(...arguments)},this.getClearAlpha=function(){return A.getClearAlpha()},this.setClearAlpha=function(){A.setClearAlpha(...arguments)},this.clear=function(_=!0,R=!0,W=!0){let B=0;if(_){let z=!1;if(se!==null){let ve=se.texture.format;z=p.has(ve)}if(z){let ve=se.texture.type,Te=m.has(ve),ge=A.getClearColor(),Me=A.getClearAlpha(),Ae=ge.r,Ge=ge.g,nt=ge.b;Te?(x[0]=Ae,x[1]=Ge,x[2]=nt,x[3]=Me,O.clearBufferuiv(O.COLOR,0,x)):(I[0]=Ae,I[1]=Ge,I[2]=nt,I[3]=Me,O.clearBufferiv(O.COLOR,0,I))}else B|=O.COLOR_BUFFER_BIT}R&&(B|=O.DEPTH_BUFFER_BIT,this.state.buffers.depth.setMask(!0)),W&&(B|=O.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),B!==0&&O.clear(B)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.setNodesHandler=function(_){_.setRenderer(this),U=_},this.dispose=function(){t.removeEventListener("webglcontextlost",Pe,!1),t.removeEventListener("webglcontextrestored",Ye,!1),t.removeEventListener("webglcontextcreationerror",xe,!1),A.dispose(),ye.dispose(),Y.dispose(),Ue.dispose(),Ne.dispose(),b.dispose(),oe.dispose(),V.dispose(),fe.dispose(),Re.dispose(),Q.dispose(),ce.dispose(),ce.removeEventListener("sessionstart",C0),ce.removeEventListener("sessionend",D0),hs.stop()};function Pe(_){_.preventDefault(),Qv("WebGLRenderer: Context Lost."),L=!0}function Ye(){Qv("WebGLRenderer: Context Restored."),L=!1;let _=Ut.autoReset,R=pe.enabled,W=pe.autoUpdate,B=pe.needsUpdate,z=pe.type;Ke(),Ut.autoReset=_,pe.enabled=R,pe.autoUpdate=W,pe.needsUpdate=B,pe.type=z}function xe(_){He("WebGLRenderer: A WebGL context could not be created. Reason: ",_.statusMessage)}function xt(_){let R=_.target;R.removeEventListener("dispose",xt),Jt(R)}function Jt(_){Nr(_),Ne.remove(_)}function Nr(_){let R=Ne.get(_).programs;R!==void 0&&(R.forEach(function(W){Q.releaseProgram(W)}),_.isShaderMaterial&&Q.releaseShaderCache(_))}this.renderBufferDirect=function(_,R,W,B,z,ve){R===null&&(R=Fn);let Te=z.isMesh&&z.matrixWorld.determinantAffine()<0,ge=FT(_,R,W,B,z);_e.setMaterial(B,Te);let Me=W.index,Ae=1;if(B.wireframe===!0){if(Me=V.getWireframeAttribute(W),Me===void 0)return;Ae=2}let Ge=W.drawRange,nt=W.attributes.position,De=Ge.start*Ae,it=(Ge.start+Ge.count)*Ae;ve!==null&&(De=Math.max(De,ve.start*Ae),it=Math.min(it,(ve.start+ve.count)*Ae)),Me!==null?(De=Math.max(De,0),it=Math.min(it,Me.count)):nt!=null&&(De=Math.max(De,0),it=Math.min(it,nt.count));let Vt=it-De;if(Vt<0||Vt===1/0)return;fe.setup(z,B,ge,W,Me);let At,Ct=X;if(Me!==null&&(At=v.get(Me),Ct=me,Ct.setIndex(At)),z.isMesh)B.wireframe===!0?(_e.setLineWidth(B.wireframeLinewidth*Un()),Ct.setMode(O.LINES)):Ct.setMode(O.TRIANGLES);else if(z.isLine){let yn=B.linewidth;yn===void 0&&(yn=1),_e.setLineWidth(yn*Un()),z.isLineSegments?Ct.setMode(O.LINES):z.isLineLoop?Ct.setMode(O.LINE_LOOP):Ct.setMode(O.LINE_STRIP)}else z.isPoints?Ct.setMode(O.POINTS):z.isSprite&&Ct.setMode(O.TRIANGLES);if(z.isBatchedMesh)if(Tt.get("WEBGL_multi_draw"))Ct.renderMultiDraw(z._multiDrawStarts,z._multiDrawCounts,z._multiDrawCount);else{let yn=z._multiDrawStarts,Ie=z._multiDrawCounts,Tn=z._multiDrawCount,pt=Me?v.get(Me).bytesPerElement:1,ps=Ne.get(B).currentProgram.getUniforms();for(let vn=0;vn<Tn;vn++)ps.setValue(O,"_gl_DrawID",vn),Ct.render(yn[vn]/pt,Ie[vn])}else if(z.isInstancedMesh)Ct.renderInstances(De,Vt,z.count);else if(W.isInstancedBufferGeometry){let yn=W._maxInstanceCount!==void 0?W._maxInstanceCount:1/0,Ie=Math.min(W.instanceCount,yn);Ct.renderInstances(De,Vt,Ie)}else Ct.render(De,Vt)};function T0(_,R,W,B){U!==null&&_.isNodeMaterial&&U.setObject(B,_),ht===!0&&K.setState(_,W,!1),_.transparent===!0&&_.side===ai&&_.forceSinglePass===!1?(_.side=gn,_.needsUpdate=!0,tc(_,R,B),_.side=ls,_.needsUpdate=!0,tc(_,R,B),_.side=ai):tc(_,R,B)}this.compile=function(_,R,W=null){W===null&&(W=_),U!==null&&U.renderStart(_,R,W),T=Y.get(W),T.init(R),S.push(T),W.traverseVisible(function(z){z.isLight&&z.layers.test(R.layers)&&(T.pushLight(z),z.castShadow&&T.pushShadow(z))}),_!==W&&_.traverseVisible(function(z){z.isLight&&z.layers.test(R.layers)&&(T.pushLight(z),z.castShadow&&T.pushShadow(z))}),T.setupLights(),U!==null&&U.updateLights(T.state.lightsArray),Dt=this.localClippingEnabled,ht=K.init(this.clippingPlanes,Dt),ht===!0&&K.setGlobalState(this.clippingPlanes,R),U!==null&&pe.render(T.state.shadowsArray,W,R);let B=new Set;return _.traverse(function(z){if(!(z.isMesh||z.isPoints||z.isLine||z.isSprite))return;let ve=z.material;if(ve)if(Array.isArray(ve))for(let Te=0;Te<ve.length;Te++){let ge=ve[Te];T0(ge,W,R,z),B.add(ge)}else T0(ve,W,R,z),B.add(ve)}),T=S.pop(),U!==null&&U.renderEnd(),B},this.compileAsync=function(_,R,W=null){let B=this.compile(_,R,W);return new Promise(z=>{function ve(){if(B.forEach(function(Te){let Me=Ne.get(Te).currentProgram;(Me===void 0||Me.isReady())&&B.delete(Te)}),B.size===0){z(_);return}setTimeout(ve,10)}Tt.get("KHR_parallel_shader_compile")!==null?ve():setTimeout(ve,10)})};let bp=null;function OT(_){bp&&bp(_)}function C0(){hs.stop()}function D0(){hs.start()}let hs=new jw;hs.setAnimationLoop(OT),typeof self<"u"&&hs.setContext(self),this.setAnimationLoop=function(_){bp=_,ce.setAnimationLoop(_),_===null?hs.stop():hs.start()},ce.addEventListener("sessionstart",C0),ce.addEventListener("sessionend",D0),this.render=function(_,R){if(R!==void 0&&R.isCamera!==!0){He("WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(L===!0)return;U!==null&&U.renderStart(_,R);let W=ce.enabled===!0&&ce.isPresenting===!0,B=k!==null&&(se===null||W)&&k.begin(P,se);if(_.matrixWorldAutoUpdate===!0&&_.updateMatrixWorld(),R.parent===null&&R.matrixWorldAutoUpdate===!0&&R.updateMatrixWorld(),ce.enabled===!0&&ce.isPresenting===!0&&(k===null||k.isCompositing()===!1)&&(ce.cameraAutoUpdate===!0&&ce.updateCamera(R),R=ce.getCamera()),_.isScene===!0&&_.onBeforeRender(P,_,R,se),T=Y.get(_,S.length),T.init(R),T.state.textureUnits=Ue.getTextureUnits(),S.push(T),ut.multiplyMatrices(R.projectionMatrix,R.matrixWorldInverse),R.isArrayCamera?ft.setFromArrayCamera(R):we.setFromProjectionMatrix(ut,gi,R.reversedDepth),Dt=this.localClippingEnabled,ht=K.init(this.clippingPlanes,Dt),D=ye.get(_,y.length),D.init(),y.push(D),this.info.render.frame++,ce.enabled===!0&&ce.isPresenting===!0){let Te=P.xr.getDepthSensingMesh();Te!==null&&wp(Te,R,-1/0,P.sortObjects)}wp(_,R,0,P.sortObjects),D.finish(),U!==null&&U.updateLights(T.state.lightsArray),P.sortObjects===!0&&D.sort(be,$e),kn=ce.enabled===!1||ce.isPresenting===!1||ce.hasDepthSensing()===!1,kn&&A.addToRenderList(D,_),this.info.autoReset===!0&&this.info.reset(),ht===!0&&K.beginShadows();let z=T.state.shadowsArray;if(pe.render(z,_,R),ht===!0&&K.endShadows(),(B&&k.hasRenderPass())===!1){let Te=D.opaque,ge=D.transmissive;if(T.setupLights(),R.isArrayCamera){let Me=R.cameras;if(ge.length>0)for(let Ae=0,Ge=Me.length;Ae<Ge;Ae++){let nt=Me[Ae];A0(Te,ge,_,nt)}kn&&A.render(_);for(let Ae=0,Ge=Me.length;Ae<Ge;Ae++){let nt=Me[Ae];I0(D,_,nt,nt.viewport)}}else ge.length>0&&A0(Te,ge,_,R),kn&&A.render(_),I0(D,_,R)}se!==null&&G===0&&(Ue.updateMultisampleRenderTarget(se),Ue.updateRenderTargetMipmap(se)),B&&k.end(P),_.isScene===!0&&_.onAfterRender(P,_,R),fe.resetDefaultState(),q=-1,C=null,S.pop(),S.length>0?(T=S[S.length-1],Ue.setTextureUnits(T.state.textureUnits),ht===!0&&K.setGlobalState(P.clippingPlanes,T.state.camera)):T=null,y.pop(),y.length>0?D=y[y.length-1]:D=null,U!==null&&U.renderEnd()};function wp(_,R,W,B){if(_.visible===!1)return;if(_.layers.test(R.layers)){if(_.isGroup)W=_.renderOrder;else if(_.isLOD)_.autoUpdate===!0&&_.update(R);else if(_.isLight)T.pushLight(_),_.castShadow&&T.pushShadow(_);else if(_.isSprite){let Te=R.isArrayCamera?ft:we;if(!_.frustumCulled||_.intersectsFrustum(Te)){B&&Et.setFromMatrixPosition(_.matrixWorld).applyMatrix4(ut);let ge=oe.update(_),Me=_.material;Me.visible&&D.push(_,ge,Me,W,Et.z,null,R)}}else if(_.isMesh||_.isLine||_.isPoints){let Te=R.isArrayCamera?ft:we;if(!_.frustumCulled||_.intersectsFrustum(Te)){let ge=oe.update(_),Me=_.material;if(B&&(_.boundingSphere!==void 0?(_.boundingSphere===null&&_.computeBoundingSphere(),Et.copy(_.boundingSphere.center)):(ge.boundingSphere===null&&ge.computeBoundingSphere(),Et.copy(ge.boundingSphere.center)),Et.applyMatrix4(_.matrixWorld).applyMatrix4(ut)),Array.isArray(Me)){let Ae=ge.groups;for(let Ge=0,nt=Ae.length;Ge<nt;Ge++){let De=Ae[Ge],it=Me[De.materialIndex];it&&it.visible&&D.push(_,ge,it,W,Et.z,De,R)}}else Me.visible&&D.push(_,ge,Me,W,Et.z,null,R)}}}let ve=_.children;for(let Te=0,ge=ve.length;Te<ge;Te++)wp(ve[Te],R,W,B)}function I0(_,R,W,B){let{opaque:z,transmissive:ve,transparent:Te}=_;T.setupLightsView(W),ht===!0&&K.setGlobalState(P.clippingPlanes,W),B&&_e.viewport(w.copy(B)),z.length>0&&Kl(z,R,W),ve.length>0&&Kl(ve,R,W),Te.length>0&&Kl(Te,R,W),_e.buffers.depth.setTest(!0),_e.buffers.depth.setMask(!0),_e.buffers.color.setMask(!0),_e.setPolygonOffset(!1)}function A0(_,R,W,B){if((W.isScene===!0?W.overrideMaterial:null)!==null)return;if(T.state.transmissionRenderTarget[B.id]===void 0){let De=Tt.has("EXT_color_buffer_half_float")||Tt.has("EXT_color_buffer_float");T.state.transmissionRenderTarget[B.id]=new ii(1,1,{generateMipmaps:!0,type:De?Hi:Yn,minFilter:Ir,samples:Math.max(4,It.samples),stencilBuffer:s,resolveDepthBuffer:!1,resolveStencilBuffer:!1,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,colorSpace:st.workingColorSpace})}let ve=T.state.transmissionRenderTarget[B.id],Te=B.viewport||w;ve.setSize(Te.z*P.transmissionResolutionScale,Te.w*P.transmissionResolutionScale);let ge=P.getRenderTarget(),Me=P.getActiveCubeFace(),Ae=P.getActiveMipmapLevel();P.setRenderTarget(ve),P.getClearColor(H),te=P.getClearAlpha(),te<1&&P.setClearColor(16777215,.5),P.clear(),kn&&A.render(W);let Ge=P.toneMapping;P.toneMapping=rr;let nt=B.viewport;if(B.viewport!==void 0&&(B.viewport=void 0),T.setupLightsView(B),ht===!0&&K.setGlobalState(P.clippingPlanes,B),Kl(_,W,B),Ue.updateMultisampleRenderTarget(ve),Ue.updateRenderTargetMipmap(ve),Tt.has("WEBGL_multisampled_render_to_texture")===!1){let De=!1;for(let it=0,Vt=R.length;it<Vt;it++){let At=R[it],{object:Ct,geometry:yn,material:Ie,group:Tn}=At;if(Ie.side===ai&&Ct.layers.test(B.layers)){let pt=Ie.side;Ie.side=gn,Ie.needsUpdate=!0,R0(Ct,W,B,yn,Ie,Tn),Ie.side=pt,Ie.needsUpdate=!0,De=!0}}De===!0&&(Ue.updateMultisampleRenderTarget(ve),Ue.updateRenderTargetMipmap(ve))}P.setRenderTarget(ge,Me,Ae),P.setClearColor(H,te),nt!==void 0&&(B.viewport=nt),P.toneMapping=Ge}function Kl(_,R,W){let B=R.isScene===!0?R.overrideMaterial:null;for(let z=0,ve=_.length;z<ve;z++){let Te=_[z],{object:ge,geometry:Me,group:Ae}=Te,Ge=Te.material;Ge.allowOverride===!0&&B!==null&&(Ge=B),ge.layers.test(W.layers)&&R0(ge,R,W,Me,Ge,Ae)}}function R0(_,R,W,B,z,ve){U!==null&&z.isNodeMaterial&&U.setObject(_,z),_.onBeforeRender(P,R,W,B,z,ve),_.modelViewMatrix.multiplyMatrices(W.matrixWorldInverse,_.matrixWorld),_.normalMatrix.getNormalMatrix(_.modelViewMatrix),z.onBeforeRender(P,R,W,B,_,ve),z.transparent===!0&&z.side===ai&&z.forceSinglePass===!1?(z.side=gn,z.needsUpdate=!0,P.renderBufferDirect(W,R,B,z,_,ve),z.side=ls,z.needsUpdate=!0,P.renderBufferDirect(W,R,B,z,_,ve),z.side=ai):P.renderBufferDirect(W,R,B,z,_,ve),_.onAfterRender(P,R,W,B,z,ve)}function N0(_){let R=0;for(let W of _)W.texture!==null&&R++;return R}function tc(_,R,W){R.isScene!==!0&&(R=Fn);let B=Ne.get(_),z=T.state.lights,ve=T.state.shadowsArray,Te=z.state.version,ge=Q.getParameters(_,z.state,ve,R,W,T.state.lightProbeGridArray),Me=Q.getProgramCacheKey(ge),Ae=B.programs;B.environment=_.isMeshStandardMaterial||_.isMeshLambertMaterial||_.isMeshPhongMaterial?R.environment:null,B.fog=R.fog;let Ge=_.isMeshStandardMaterial||_.isMeshLambertMaterial&&!_.envMap||_.isMeshPhongMaterial&&!_.envMap;B.envMap=b.get(_.envMap||B.environment,Ge),B.envMapRotation=B.environment!==null&&_.envMap===null?R.environmentRotation:_.envMapRotation,Ae===void 0&&(_.addEventListener("dispose",xt),Ae=new Map,B.programs=Ae,B.programVariants=new Map);let nt=Ae.get(Me);if(nt!==void 0){if(B.currentProgram===nt&&B.lightsStateVersion===Te)return O0(_,ge),nt}else ge.uniforms=Q.getUniforms(_),U!==null&&_.isNodeMaterial&&U.build(_,W,ge),_.onBeforeCompile(ge,P),nt=Q.acquireProgram(ge,Me),Ae.set(Me,nt),B.uniforms=ge.uniforms;let De=B.uniforms;return(!_.isShaderMaterial&&!_.isRawShaderMaterial||_.clipping===!0)&&(De.clippingPlanes=K.uniform),O0(_,ge),B.needsLights=UT(_),B.lightsStateVersion=Te,B.needsLights&&(De.ambientLightColor.value=z.state.ambient,De.lightProbe.value=z.state.probe,De.sunLights.value=z.state.sun,De.sunLightShadows.value=z.state.sunShadow,De.directionalLights.value=z.state.directional,De.directionalLightShadows.value=z.state.directionalShadow,De.spotLights.value=z.state.spot,De.spotLightShadows.value=z.state.spotShadow,De.rectAreaLights.value=z.state.rectArea,De.ltc_1.value=z.state.rectAreaLTC1,De.ltc_2.value=z.state.rectAreaLTC2,De.pointLights.value=z.state.point,De.pointLightShadows.value=z.state.pointShadow,De.hemisphereLights.value=z.state.hemi,De.sunShadowMatrix.value=z.state.sunShadowMatrix,De.sunShadowCascade.value=z.state.sunShadowCascade,De.directionalShadowMatrix.value=z.state.directionalShadowMatrix,De.spotLightMatrix.value=z.state.spotLightMatrix,De.spotLightMap.value=z.state.spotLightMap,De.pointShadowMatrix.value=z.state.pointShadowMatrix),B.numLightProbeGrids=N0(T.state.lightProbeGridArray),B.currentProgram=nt,B.uniformsList=null,nt}function LT(_,R,W,B,z){let ve=Ne.get(_),Te=ve.currentProgram.id+","+B+","+z,ge=ve.programVariants.get(Te);return ge===void 0?(ge=tc(_,R,W),ve.programVariants.set(Te,ge)):(ve.currentProgram=ge,ve.uniformsList=null,ve.outputColorSpace=B,ve.toneMapping=z),ge}function P0(_){if(_.uniformsList===null){let R=_.currentProgram.getUniforms();_.uniformsList=Za.seqWithValue(R.seq,_.uniforms)}return _.uniformsList}function O0(_,R){let W=Ne.get(_);W.outputColorSpace=R.outputColorSpace,W.batching=R.batching,W.batchingColor=R.batchingColor,W.instancing=R.instancing,W.instancingColor=R.instancingColor,W.instancingMorph=R.instancingMorph,W.skinning=R.skinning,W.morphTargets=R.morphTargets,W.morphNormals=R.morphNormals,W.morphColors=R.morphColors,W.morphTargetsCount=R.morphTargetsCount,W.numClippingPlanes=R.numClippingPlanes,W.numIntersection=R.numClipIntersection,W.vertexAlphas=R.vertexAlphas,W.vertexTangents=R.vertexTangents,W.toneMapping=R.toneMapping}function FT(_,R,W,B,z){R.isScene!==!0&&(R=Fn),Ue.resetTextureUnits();let ve=R.fog,Te=B.isMeshStandardMaterial||B.isMeshLambertMaterial||B.isMeshPhongMaterial?R.environment:null,ge=se===null?P.outputColorSpace:se.isXRRenderTarget===!0?se.texture.colorSpace:st.workingColorSpace,Me=B.isMeshStandardMaterial||B.isMeshLambertMaterial&&!B.envMap||B.isMeshPhongMaterial&&!B.envMap,Ae=b.get(B.envMap||Te,Me),Ge=B.vertexColors===!0&&!!W.attributes.color&&W.attributes.color.itemSize===4,nt=!!W.attributes.tangent&&(!!B.normalMap||B.anisotropy>0),De=!!W.morphAttributes.position,it=!!W.morphAttributes.normal,Vt=!!W.morphAttributes.color,At=rr;B.toneMapped&&(se===null||se.isXRRenderTarget===!0)&&(At=P.toneMapping);let Ct=W.morphAttributes.position||W.morphAttributes.normal||W.morphAttributes.color,yn=Ct!==void 0?Ct.length:0,Ie=Ne.get(B),Tn=T.state.lights;if(ht===!0&&(Dt===!0||_!==C)){let Ft=_===C&&B.id===q;K.setState(B,_,Ft)}let pt=!1,ps=!1;B.version===Ie.__version?Ie.needsLights&&Ie.lightsStateVersion!==Tn.state.version||z.isBatchedMesh&&Ie.batching===!1||!z.isBatchedMesh&&Ie.batching===!0||z.isBatchedMesh&&Ie.batchingColor===!0&&z._colorsTexture===null||z.isBatchedMesh&&Ie.batchingColor===!1&&z._colorsTexture!==null||z.isInstancedMesh&&Ie.instancing===!1||!z.isInstancedMesh&&Ie.instancing===!0||z.isSkinnedMesh&&Ie.skinning===!1||!z.isSkinnedMesh&&Ie.skinning===!0||z.isInstancedMesh&&Ie.instancingColor===!0&&z.instanceColor===null||z.isInstancedMesh&&Ie.instancingColor===!1&&z.instanceColor!==null||z.isInstancedMesh&&Ie.instancingMorph===!0&&z.morphTexture===null||z.isInstancedMesh&&Ie.instancingMorph===!1&&z.morphTexture!==null||Ie.envMap!==Ae||B.fog===!0&&Ie.fog!==ve||Ie.numClippingPlanes!==void 0&&(Ie.numClippingPlanes!==K.numPlanes||Ie.numIntersection!==K.numIntersection)||Ie.vertexAlphas!==Ge||Ie.vertexTangents!==nt||Ie.morphTargets!==De||Ie.morphNormals!==it||Ie.morphColors!==Vt||Ie.morphTargetsCount!==yn||Ie.numLightProbeGrids!==N0(T.state.lightProbeGridArray)?pt=!0:(Ie.outputColorSpace!==ge||Ie.toneMapping!==At)&&(ps=!0):(pt=!0,Ie.__version=B.version);let vn=Ie.currentProgram;(pt===!0||ps===!0)&&(vn=ps===!0?LT(B,R,z,ge,At):tc(B,R,z),U&&B.isNodeMaterial&&U.onUpdateProgram(B,vn,Ie));let Jl=!1,Pr=!1,ms=!1,dt=vn.getUniforms(),cn=Ie.uniforms;if(_e.useProgram(vn.program)&&(Jl=!0,Pr=!0,ms=!0),B.id!==q&&(q=B.id,Pr=!0),Jl||C!==_){_e.buffers.depth.getReversed()&&_.reversedDepth!==!0&&(_._reversedDepth=!0,_.updateProjectionMatrix()),dt.setValue(O,"projectionMatrix",_.projectionMatrix),dt.setValue(O,"viewMatrix",_.matrixWorldInverse);let Qt=dt.map.cameraPosition;Qt!==void 0&&Qt.setValue(O,Kt.setFromMatrixPosition(_.matrixWorld)),It.logarithmicDepthBuffer&&dt.setValue(O,"logDepthBufFC",2/(Math.log(_.far+1)/Math.LN2)),(B.isMeshPhongMaterial||B.isMeshToonMaterial||B.isMeshLambertMaterial||B.isMeshBasicMaterial||B.isMeshStandardMaterial||B.isShaderMaterial)&&dt.setValue(O,"isOrthographic",_.isOrthographicCamera===!0),C!==_&&(C=_,Pr=!0,ms=!0)}if(Ie.needsLights&&(Tn.state.sunShadowMap.length>0&&dt.setValue(O,"sunShadowMap",Tn.state.sunShadowMap,Ue),Tn.state.directionalShadowMap.length>0&&dt.setValue(O,"directionalShadowMap",Tn.state.directionalShadowMap,Ue),Tn.state.spotShadowMap.length>0&&dt.setValue(O,"spotShadowMap",Tn.state.spotShadowMap,Ue),Tn.state.pointShadowMap.length>0&&dt.setValue(O,"pointShadowMap",Tn.state.pointShadowMap,Ue)),z.isSkinnedMesh){dt.setOptional(O,z,"bindMatrix"),dt.setOptional(O,z,"bindMatrixInverse");let Ft=z.skeleton;Ft&&(Ft.boneTexture===null&&Ft.computeBoneTexture(),dt.setValue(O,"boneTexture",Ft.boneTexture,Ue))}z.isBatchedMesh&&(dt.setOptional(O,z,"batchingTexture"),dt.setValue(O,"batchingTexture",z._matricesTexture,Ue),dt.setOptional(O,z,"batchingIdTexture"),dt.setValue(O,"batchingIdTexture",z._indirectTexture,Ue),dt.setOptional(O,z,"batchingColorTexture"),z._colorsTexture!==null&&dt.setValue(O,"batchingColorTexture",z._colorsTexture,Ue));let xi=W.morphAttributes;if((xi.position!==void 0||xi.normal!==void 0||xi.color!==void 0)&&J.update(z,W,vn),(Pr||Ie.receiveShadow!==z.receiveShadow)&&(Ie.receiveShadow=z.receiveShadow,dt.setValue(O,"receiveShadow",z.receiveShadow)),(B.isMeshStandardMaterial||B.isMeshLambertMaterial||B.isMeshPhongMaterial)&&B.envMap===null&&R.environment!==null&&(cn.envMapIntensity.value=R.environmentIntensity),cn.dfgLUT!==void 0&&(cn.dfgLUT.value=TU()),Pr){if(dt.setValue(O,"toneMappingExposure",P.toneMappingExposure),Ie.needsLights&&kT(cn,ms),ve&&B.fog===!0&&de.refreshFogUniforms(cn,ve),de.refreshMaterialUniforms(cn,B,ne,re,T.state.transmissionRenderTarget[_.id]),Ie.needsLights&&Ie.numLightProbeGrids>0){let Ft=M,Qt=0;for(let ar of T.state.lightProbeGridArray)ar.texture!==null&&(Ft.textures[Qt]=ar.texture,Ft.min[Qt]=ar.boundingBox.min,Ft.max[Qt]=ar.boundingBox.max,Ft.resolution[Qt]=ar.resolution,Qt++);for(let ar in Ft)Ft[ar].length=Qt;cn.probesSH.value=Ft.textures,cn.probesMin.value=Ft.min,cn.probesMax.value=Ft.max,cn.probesResolution.value=Ft.resolution}Za.upload(O,P0(Ie),cn,Ue)}if(B.isShaderMaterial&&B.uniformsNeedUpdate===!0&&(Za.upload(O,P0(Ie),cn,Ue),B.uniformsNeedUpdate=!1),B.isSpriteMaterial&&dt.setValue(O,"center",z.center),dt.setValue(O,"modelViewMatrix",z.modelViewMatrix),dt.setValue(O,"normalMatrix",z.normalMatrix),dt.setValue(O,"modelMatrix",z.matrixWorld),B.uniformsGroups!==void 0){let Ft=B.uniformsGroups;for(let Qt=0,ar=Ft.length;Qt<ar;Qt++){let F0=Ft[Qt];Re.update(F0,vn),Re.bind(F0,vn)}}return vn}function kT(_,R){_.ambientLightColor.needsUpdate=R,_.lightProbe.needsUpdate=R,_.sunLights.needsUpdate=R,_.sunLightShadows.needsUpdate=R,_.directionalLights.needsUpdate=R,_.directionalLightShadows.needsUpdate=R,_.pointLights.needsUpdate=R,_.pointLightShadows.needsUpdate=R,_.spotLights.needsUpdate=R,_.spotLightShadows.needsUpdate=R,_.rectAreaLights.needsUpdate=R,_.hemisphereLights.needsUpdate=R}function UT(_){return _.isMeshLambertMaterial||_.isMeshToonMaterial||_.isMeshPhongMaterial||_.isMeshStandardMaterial||_.isShadowMaterial||_.isShaderMaterial&&_.lights===!0}this.getActiveCubeFace=function(){return Z},this.getActiveMipmapLevel=function(){return G},this.getRenderTarget=function(){return se},this.setRenderTargetTextures=function(_,R,W){let B=Ne.get(_);B.__autoAllocateDepthBuffer=_.resolveDepthBuffer===!1,B.__autoAllocateDepthBuffer===!1&&(B.__useRenderToTexture=!1),Ne.get(_.texture).__webglTexture=R,Ne.get(_.depthTexture).__webglTexture=B.__autoAllocateDepthBuffer?void 0:W,B.__hasExternalTextures=!0},this.setRenderTargetFramebuffer=function(_,R){let W=Ne.get(_);W.__webglFramebuffer=R,W.__useDefaultFramebuffer=R===void 0},this.setRenderTarget=function(_,R=0,W=0){se=_,Z=R,G=W;let B=null,z=!1,ve=!1;if(_){let ge=Ne.get(_);if(ge.__useDefaultFramebuffer!==void 0){_e.bindFramebuffer(O.FRAMEBUFFER,ge.__webglFramebuffer),w.copy(_.viewport),ee.copy(_.scissor),le=_.scissorTest,_e.viewport(w),_e.scissor(ee),_e.setScissorTest(le),q=-1;return}else if(ge.__webglFramebuffer===void 0)Ue.setupRenderTarget(_);else if(ge.__hasExternalTextures)Ue.rebindTextures(_,Ne.get(_.texture).__webglTexture,Ne.get(_.depthTexture).__webglTexture);else if(_.depthBuffer){let Ge=_.depthTexture;if(ge.__boundDepthTexture!==Ge){if(Ge!==null&&Ne.has(Ge)&&(_.width!==Ge.image.width||_.height!==Ge.image.height))throw new Error("THREE.WebGLRenderer: Attached DepthTexture is initialized to the incorrect size.");Ue.setupDepthRenderbuffer(_)}}let Me=_.texture;(Me.isData3DTexture||Me.isDataArrayTexture||Me.isCompressedArrayTexture)&&(ve=!0);let Ae=Ne.get(_).__webglFramebuffer;_.isWebGLCubeRenderTarget?(Array.isArray(Ae[R])?B=Ae[R][W]:B=Ae[R],z=!0):_.samples>0&&Ue.useMultisampledRTT(_)===!1?B=Ne.get(_).__webglMultisampledFramebuffer:Array.isArray(Ae)?B=Ae[W]:B=Ae,w.copy(_.viewport),ee.copy(_.scissor),le=_.scissorTest}else w.copy(Ee).multiplyScalar(ne).floor(),ee.copy(Oe).multiplyScalar(ne).floor(),le=ze;if(W!==0&&(B=$),_e.bindFramebuffer(O.FRAMEBUFFER,B)&&_e.drawBuffers(_,B),_e.viewport(w),_e.scissor(ee),_e.setScissorTest(le),z){let ge=Ne.get(_.texture);O.framebufferTexture2D(O.FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_CUBE_MAP_POSITIVE_X+R,ge.__webglTexture,W)}else if(ve){let ge=R;for(let Me=0;Me<_.textures.length;Me++){let Ae=Ne.get(_.textures[Me]);O.framebufferTextureLayer(O.FRAMEBUFFER,O.COLOR_ATTACHMENT0+Me,Ae.__webglTexture,W,ge)}}else if(_!==null&&W!==0){let ge=Ne.get(_.texture);O.framebufferTexture2D(O.FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_2D,ge.__webglTexture,W)}q=-1};function L0(_){let R=Ne.get(_);return(R.__readFormat!==_.format||R.__readType!==_.type)&&(R.__readFormat=_.format,R.__readType=_.type,R.__formatReadable=It.textureFormatReadable(_.format),R.__typeReadable=It.textureTypeReadable(_.type)),R}this.readRenderTargetPixels=function(_,R,W,B,z,ve,Te,ge=0){if(!(_&&_.isWebGLRenderTarget)){He("WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let Me=Ne.get(_).__webglFramebuffer;if(_.isWebGLCubeRenderTarget&&Te!==void 0&&(Me=Me[Te],Array.isArray(Me)&&(Me=Me[0])),Me){_e.bindFramebuffer(O.FRAMEBUFFER,Me);try{let Ae=_.textures[ge],Ge=Ae.format,nt=Ae.type;_.textures.length>1&&O.readBuffer(O.COLOR_ATTACHMENT0+ge);let De=L0(Ae);if(De.__formatReadable===!1){He("WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}if(De.__typeReadable===!1){He("WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}R>=0&&R<=_.width-B&&W>=0&&W<=_.height-z&&O.readPixels(R,W,B,z,ue.convert(Ge),ue.convert(nt),ve)}finally{let Ae=se!==null?Ne.get(se).__webglFramebuffer:null;_e.bindFramebuffer(O.FRAMEBUFFER,Ae)}}},this.readRenderTargetPixelsAsync=async function(_,R,W,B,z,ve,Te,ge=0){if(!(_&&_.isWebGLRenderTarget))throw new Error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");let Me=Ne.get(_).__webglFramebuffer;if(_.isWebGLCubeRenderTarget&&Te!==void 0&&(Me=Me[Te],Array.isArray(Me)&&(Me=Me[0])),Me)if(R>=0&&R<=_.width-B&&W>=0&&W<=_.height-z){_e.bindFramebuffer(O.FRAMEBUFFER,Me);let Ae=_.textures[ge],Ge=Ae.format,nt=Ae.type;_.textures.length>1&&O.readBuffer(O.COLOR_ATTACHMENT0+ge);let De=L0(Ae);if(De.__formatReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in RGBA or implementation defined format.");if(De.__typeReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in UnsignedByteType or implementation defined type.");let it=O.createBuffer();O.bindBuffer(O.PIXEL_PACK_BUFFER,it),O.bufferData(O.PIXEL_PACK_BUFFER,ve.byteLength,O.STREAM_READ),O.readPixels(R,W,B,z,ue.convert(Ge),ue.convert(nt),0),O.bindBuffer(O.PIXEL_PACK_BUFFER,null);let Vt=se!==null?Ne.get(se).__webglFramebuffer:null;_e.bindFramebuffer(O.FRAMEBUFFER,Vt);let At=O.fenceSync(O.SYNC_GPU_COMMANDS_COMPLETE,0);return O.flush(),await mw(O,At,4),O.bindBuffer(O.PIXEL_PACK_BUFFER,it),O.getBufferSubData(O.PIXEL_PACK_BUFFER,0,ve),O.bindBuffer(O.PIXEL_PACK_BUFFER,null),O.deleteBuffer(it),O.deleteSync(At),ve}else throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: requested read bounds are out of range.")},this.copyFramebufferToTexture=function(_,R=null,W=0){let B=Math.pow(2,-W),z=Math.floor(_.image.width*B),ve=Math.floor(_.image.height*B),Te=R!==null?R.x:0,ge=R!==null?R.y:0;Ue.setTexture2D(_,0),O.copyTexSubImage2D(O.TEXTURE_2D,W,0,0,Te,ge,z,ve),_e.unbindTexture()},this.copyTextureToTexture=function(_,R,W=null,B=null,z=0,ve=0){let Te,ge,Me,Ae,Ge,nt,De,it,Vt,At=_.isCompressedTexture?_.mipmaps[ve]:_.image;if(W!==null)Te=W.max.x-W.min.x,ge=W.max.y-W.min.y,Me=W.isBox3?W.max.z-W.min.z:1,Ae=W.min.x,Ge=W.min.y,nt=W.isBox3?W.min.z:0;else{let dt=Math.pow(2,-z);Te=Math.floor(At.width*dt),ge=Math.floor(At.height*dt),_.isDataArrayTexture?Me=At.depth:_.isData3DTexture?Me=Math.floor(At.depth*dt):Me=1,Ae=0,Ge=0,nt=0}B!==null?(De=B.x,it=B.y,Vt=B.z):(De=0,it=0,Vt=0);let Ct=ue.convert(R.format),yn=ue.convert(R.type),Ie;R.isData3DTexture?(Ue.setTexture3D(R,0),Ie=O.TEXTURE_3D):R.isDataArrayTexture||R.isCompressedArrayTexture?(Ue.setTexture2DArray(R,0),Ie=O.TEXTURE_2D_ARRAY):(Ue.setTexture2D(R,0),Ie=O.TEXTURE_2D),_e.activeTexture(O.TEXTURE0),_e.pixelStorei(O.UNPACK_FLIP_Y_WEBGL,R.flipY),_e.pixelStorei(O.UNPACK_PREMULTIPLY_ALPHA_WEBGL,R.premultiplyAlpha),_e.pixelStorei(O.UNPACK_ALIGNMENT,R.unpackAlignment);let Tn=_e.getParameter(O.UNPACK_ROW_LENGTH),pt=_e.getParameter(O.UNPACK_IMAGE_HEIGHT),ps=_e.getParameter(O.UNPACK_SKIP_PIXELS),vn=_e.getParameter(O.UNPACK_SKIP_ROWS),Jl=_e.getParameter(O.UNPACK_SKIP_IMAGES);_e.pixelStorei(O.UNPACK_ROW_LENGTH,At.width),_e.pixelStorei(O.UNPACK_IMAGE_HEIGHT,At.height),_e.pixelStorei(O.UNPACK_SKIP_PIXELS,Ae),_e.pixelStorei(O.UNPACK_SKIP_ROWS,Ge),_e.pixelStorei(O.UNPACK_SKIP_IMAGES,nt);let Pr=_.isDataArrayTexture||_.isData3DTexture,ms=R.isDataArrayTexture||R.isData3DTexture;if(_.isDepthTexture){let dt=Ne.get(_),cn=Ne.get(R),xi=Ne.get(dt.__renderTarget),Ft=Ne.get(cn.__renderTarget);_e.bindFramebuffer(O.READ_FRAMEBUFFER,xi.__webglFramebuffer),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,Ft.__webglFramebuffer);for(let Qt=0;Qt<Me;Qt++)Pr&&(O.framebufferTextureLayer(O.READ_FRAMEBUFFER,O.COLOR_ATTACHMENT0,Ne.get(_).__webglTexture,z,nt+Qt),O.framebufferTextureLayer(O.DRAW_FRAMEBUFFER,O.COLOR_ATTACHMENT0,Ne.get(R).__webglTexture,ve,Vt+Qt)),O.blitFramebuffer(Ae,Ge,Ae+Te,Ge+ge,De,it,De+Te,it+ge,O.DEPTH_BUFFER_BIT,O.NEAREST);_e.bindFramebuffer(O.READ_FRAMEBUFFER,null),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,null)}else if(z!==0||_.isRenderTargetTexture||Ne.has(_)){let dt=Ne.get(_),cn=Ne.get(R);_e.bindFramebuffer(O.READ_FRAMEBUFFER,N),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,j);for(let xi=0;xi<Me;xi++)Pr?O.framebufferTextureLayer(O.READ_FRAMEBUFFER,O.COLOR_ATTACHMENT0,dt.__webglTexture,z,nt+xi):O.framebufferTexture2D(O.READ_FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_2D,dt.__webglTexture,z),ms?O.framebufferTextureLayer(O.DRAW_FRAMEBUFFER,O.COLOR_ATTACHMENT0,cn.__webglTexture,ve,Vt+xi):O.framebufferTexture2D(O.DRAW_FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_2D,cn.__webglTexture,ve),z!==0?O.blitFramebuffer(Ae,Ge,Ae+Te,Ge+ge,De,it,De+Te,it+ge,O.COLOR_BUFFER_BIT,O.NEAREST):ms?O.copyTexSubImage3D(Ie,ve,De,it,Vt+xi,Ae,Ge,Te,ge):O.copyTexSubImage2D(Ie,ve,De,it,Ae,Ge,Te,ge);_e.bindFramebuffer(O.READ_FRAMEBUFFER,null),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,null)}else ms?_.isDataTexture||_.isData3DTexture?O.texSubImage3D(Ie,ve,De,it,Vt,Te,ge,Me,Ct,yn,At.data):R.isCompressedArrayTexture?O.compressedTexSubImage3D(Ie,ve,De,it,Vt,Te,ge,Me,Ct,At.data):O.texSubImage3D(Ie,ve,De,it,Vt,Te,ge,Me,Ct,yn,At):_.isDataTexture?O.texSubImage2D(O.TEXTURE_2D,ve,De,it,Te,ge,Ct,yn,At.data):_.isCompressedTexture?O.compressedTexSubImage2D(O.TEXTURE_2D,ve,De,it,At.width,At.height,Ct,At.data):O.texSubImage2D(O.TEXTURE_2D,ve,De,it,Te,ge,Ct,yn,At);_e.pixelStorei(O.UNPACK_ROW_LENGTH,Tn),_e.pixelStorei(O.UNPACK_IMAGE_HEIGHT,pt),_e.pixelStorei(O.UNPACK_SKIP_PIXELS,ps),_e.pixelStorei(O.UNPACK_SKIP_ROWS,vn),_e.pixelStorei(O.UNPACK_SKIP_IMAGES,Jl),ve===0&&R.generateMipmaps===!0&&R.mipmapsAutoUpdate===!0&&O.generateMipmap(Ie),_e.unbindTexture()},this.initRenderTarget=function(_){Ne.get(_).__webglFramebuffer===void 0&&Ue.setupRenderTarget(_)},this.initTexture=function(_){_.isCubeTexture?Ue.setTextureCube(_,0):_.isData3DTexture?Ue.setTexture3D(_,0):_.isDataArrayTexture||_.isCompressedArrayTexture?Ue.setTexture2DArray(_,0):Ue.setTexture2D(_,0),_e.unbindTexture()},this.resetState=function(){Z=0,G=0,se=null,_e.reset(),fe.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return gi}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(e){this._outputColorSpace=e;let t=this.getContext();t.drawingBufferColorSpace=st._getDrawingBufferColorSpace(e),t.unpackColorSpace=st._getUnpackColorSpace()}};var Xl=new F;function Ei(n,e,t,i,r,s){let o=2*Math.PI*r/4,a=Math.max(s-2*r,0),c=Math.PI/4;Xl.copy(e),Xl[i]=0,Xl.normalize();let l=.5*o/(o+a),u=1-Xl.angleTo(n)/c;return Math.sign(Xl[t])===1?u*l:a/(o+a)+l+l*(1-u)}var ds=class n extends qn{constructor(e=1,t=1,i=1,r=2,s=.1){let o=r*2+1;if(s=Math.min(e/2,t/2,i/2,s),super(1,1,1,o,o,o),this.type="RoundedBoxGeometry",this.parameters={width:e,height:t,depth:i,segments:r,radius:s},o===1)return;let a=this.toNonIndexed();this.index=null,this.attributes.position=a.attributes.position,this.attributes.normal=a.attributes.normal,this.attributes.uv=a.attributes.uv;let c=new F,l=new F,u=new F(e,t,i).divideScalar(2).subScalar(s),d=this.attributes.position.array,f=this.attributes.normal.array,h=this.attributes.uv.array,g=d.length/6,E=new F,p=.5/o;for(let m=0,x=0;m<d.length;m+=3,x+=2)switch(c.fromArray(d,m),l.copy(c),l.x-=Math.sign(l.x)*p,l.y-=Math.sign(l.y)*p,l.z-=Math.sign(l.z)*p,l.normalize(),d[m+0]=u.x*Math.sign(c.x)+l.x*s,d[m+1]=u.y*Math.sign(c.y)+l.y*s,d[m+2]=u.z*Math.sign(c.z)+l.z*s,f[m+0]=l.x,f[m+1]=l.y,f[m+2]=l.z,Math.floor(m/g)){case 0:E.set(1,0,0),h[x+0]=Ei(E,l,"z","y",s,i),h[x+1]=1-Ei(E,l,"y","z",s,t);break;case 1:E.set(-1,0,0),h[x+0]=1-Ei(E,l,"z","y",s,i),h[x+1]=1-Ei(E,l,"y","z",s,t);break;case 2:E.set(0,1,0),h[x+0]=1-Ei(E,l,"x","z",s,e),h[x+1]=Ei(E,l,"z","x",s,i);break;case 3:E.set(0,-1,0),h[x+0]=1-Ei(E,l,"x","z",s,e),h[x+1]=1-Ei(E,l,"z","x",s,i);break;case 4:E.set(0,0,1),h[x+0]=1-Ei(E,l,"x","y",s,e),h[x+1]=1-Ei(E,l,"y","x",s,t);break;case 5:E.set(0,0,-1),h[x+0]=Ei(E,l,"x","y",s,e),h[x+1]=1-Ei(E,l,"y","x",s,t);break}}static fromJSON(e){return new n(e.width,e.height,e.depth,e.segments,e.radius)}};var yp=class extends so{constructor(){super(),this.name="RoomEnvironment",this.position.y=-3.5;let e=new qn;e.deleteAttribute("uv");let t=new si({side:gn}),i=new si,r=new cs(16777215,900,28,2);r.position.set(.418,16.199,.3),this.add(r);let s=new lt(e,t);s.position.set(-.757,13.219,.717),s.scale.set(31.713,28.305,28.591),this.add(s);let o=new ns(e,i,6),a=new Ht;a.position.set(-10.906,2.009,1.846),a.rotation.set(0,-.195,0),a.scale.set(2.328,7.905,4.651),a.updateMatrix(),o.setMatrixAt(0,a.matrix),a.position.set(-5.607,-.754,-.758),a.rotation.set(0,.994,0),a.scale.set(1.97,1.534,3.955),a.updateMatrix(),o.setMatrixAt(1,a.matrix),a.position.set(6.167,.857,7.803),a.rotation.set(0,.561,0),a.scale.set(3.927,6.285,3.687),a.updateMatrix(),o.setMatrixAt(2,a.matrix),a.position.set(-2.017,.018,6.124),a.rotation.set(0,.333,0),a.scale.set(2.002,4.566,2.064),a.updateMatrix(),o.setMatrixAt(3,a.matrix),a.position.set(2.291,-.756,-2.621),a.rotation.set(0,-.286,0),a.scale.set(1.546,1.552,1.496),a.updateMatrix(),o.setMatrixAt(4,a.matrix),a.position.set(-2.193,-.369,-5.547),a.rotation.set(0,.516,0),a.scale.set(3.875,3.487,2.986),a.updateMatrix(),o.setMatrixAt(5,a.matrix),this.add(o);let c=new lt(e,Qa(50));c.position.set(-16.116,14.37,8.208),c.scale.set(.1,2.428,2.739),this.add(c);let l=new lt(e,Qa(50));l.position.set(-16.109,18.021,-8.207),l.scale.set(.1,2.425,2.751),this.add(l);let u=new lt(e,Qa(17));u.position.set(14.904,12.198,-1.832),u.scale.set(.15,4.265,6.331),this.add(u);let d=new lt(e,Qa(43));d.position.set(-.462,8.89,14.52),d.scale.set(4.38,5.441,.088),this.add(d);let f=new lt(e,Qa(20));f.position.set(3.235,11.486,-12.541),f.scale.set(2.5,2,.1),this.add(f);let h=new lt(e,Qa(100));h.position.set(0,20,0),h.scale.set(1,.1,1),this.add(h)}dispose(){let e=new Set;this.traverse(t=>{t.isMesh&&(e.add(t.geometry),e.add(t.material))});for(let t of e)t.dispose()}};function Qa(n){return new Il({color:0,emissive:16777215,emissiveIntensity:n})}var CU={matte:{roughness:.75,metalness:0},gloss:{roughness:.25,metalness:.05},metal:{roughness:.3,metalness:.85}},v0=new Map;function nT(n,e="matte"){let t=`${e}:${n}`,i=v0.get(t);if(i)return i;let r=new si(he({color:n},CU[e]));return v0.set(t,r),r}function iT(){v0.clear()}function Rt(n,e,t=0,i=0,r=0,s="matte"){let o=new lt(n,nT(e,s));return o.position.set(t,i,r),o.castShadow=!0,o.receiveShadow=!0,o}function DU(n,e){return new Xe(n).multiplyScalar(e).getHex()}function rT(n){n.traverse(e=>{if(!(e instanceof lt||e instanceof oo))return;e instanceof ns&&e.dispose(),e.geometry.dispose(),(Array.isArray(e.material)?e.material:[e.material]).forEach(IU)})}function IU(n){for(let e of Object.values(n))e instanceof an&&e.dispose();n.dispose()}function po(n,e,t=n){let i=document.createElement("canvas");i.width=n,i.height=t;let r=i.getContext("2d");r&&e(r);let s=new bl(i);return s.colorSpace=sn,s}function sT(){return po(8,n=>{let e=n.createLinearGradient(0,0,0,512);e.addColorStop(0,"#88b5c9"),e.addColorStop(.45,"#c4dfd9"),e.addColorStop(.8,"#e6f1ea"),e.addColorStop(1,"#eaf2ea"),n.fillStyle=e,n.fillRect(0,0,8,512)},512)}function oT({text:n,fill:e,stroke:t,fontPx:i}){return po(256,r=>{r.font=`800 ${i}px system-ui, -apple-system, sans-serif`,r.textAlign="center",r.textBaseline="middle",r.lineJoin="round",r.lineWidth=i*.18,r.strokeStyle=t,r.strokeText(n,128,132),r.fillStyle=e,r.fillText(n,128,132)})}function AU(){return po(128,n=>{n.fillStyle="rgba(120, 72, 40, 0.75)";let e=(t,i,r,s)=>{n.beginPath(),n.ellipse(t,i,r,s,0,0,Math.PI*2),n.fill()};e(64,82,30,24),e(30,50,11,15),e(54,32,11,15),e(76,32,11,15),e(98,50,11,15)})}var RU={1:[[.5,.5]],2:[[.27,.27],[.73,.73]],3:[[.27,.27],[.5,.5],[.73,.73]],4:[[.27,.27],[.73,.27],[.27,.73],[.73,.73]],5:[[.27,.27],[.73,.27],[.5,.5],[.27,.73],[.73,.73]],6:[[.27,.27],[.73,.27],[.27,.5],[.73,.5],[.27,.73],[.73,.73]]};function aT(n){return po(256,t=>{t.fillStyle="#fffaf0",t.fillRect(0,0,256,256);let i=n===1?"#d7263d":"#1d1d26";for(let[r,s]of RU[n]){let o=n===1?40:26,a=t.createRadialGradient(r*256-6,s*256-6,2,r*256,s*256,o);a.addColorStop(0,"#5a5a66"),a.addColorStop(.35,i),a.addColorStop(1,i),t.fillStyle=a,t.beginPath(),t.arc(r*256,s*256,o,0,Math.PI*2),t.fill()}})}function _0(){return po(64,n=>{let e=n.createRadialGradient(32,32,2,32,32,32);e.addColorStop(0,"rgba(20,30,50,0.9)"),e.addColorStop(1,"rgba(20,30,50,0)"),n.fillStyle=e,n.fillRect(0,0,64,64)})}function cT(){return po(256,n=>{n.shadowColor="rgba(15,25,15,0.9)",n.shadowBlur=36,n.shadowOffsetX=1e3,n.fillRect(-952,48,160,160),n.fillRect(-952,48,160,160)})}function lT(){return po(64,n=>{let e=n.createRadialGradient(32,32,0,32,32,32);e.addColorStop(0,"rgba(255,255,255,1)"),e.addColorStop(1,"rgba(255,255,255,0)"),n.fillStyle=e,n.fillRect(0,0,64,64)})}function uT(n,e,t,i){let r=n==="jackpot"||n==="dog-prize",s=i*.45,o=i-s,a=new Pt;return a.add(Rt(new ds(t+.1,s,t+.1,2,.05),r?14263361:DU(e,.72),0,s/2,0,r?"metal":"matte"),Rt(new ds(t-.06,o+.04,t-.06,3,.09),e,0,s+o/2-.02,0,"gloss")),a}function dT(){let n=new Pt;n.add(Rt(new rs(.95,.11,8,28).rotateX(Math.PI/2),3116874,0,.1));let e=new vi(.07,8,6);for(let t=0;t<8;t++){let i=t/8*Math.PI*2;n.add(Rt(e,14100029,Math.cos(i)*.95,.2,Math.sin(i)*.95,"gloss"))}return n}function NU(){let n=new Pt;return n.add(Rt(new Ui(.17,.17,.55,16),15398655,0,.3,0,"gloss"),Rt(new Ui(.175,.175,.12,16),16757713,0,.17,0,"gloss"),Rt(new Ui(.19,.19,.08,16),16027569,0,.62,0,"gloss"),Rt(new Dl(.09,.22,12),16769202,0,.77,0,"gloss")),n}function PU(){let n=new Pt;return n.add(Rt(new Ui(.3,.3,.05,20),16748472,0,.05,0,"gloss"),Rt(new vi(.12,12,10),16765408,0,.14,0,"gloss"),Rt(new rs(.15,.035,8,16).rotateX(Math.PI/2),16740261,0,.1,.3,"gloss")),n}function OU(){let n=new Pt,e=new vi(.03,6,6);return n.add(Rt(new vi(.28,16,12),16765503,0,.28,0,"gloss"),Rt(new vi(.18,12,10),16765503,0,.58,.14,"gloss"),Rt(new qn(.16,.05,.12),16747039,0,.55,.3,"gloss"),Rt(e,1118481,-.08,.63,.27,"gloss"),Rt(e,1118481,.08,.63,.27,"gloss")),n}function LU(){let n=new Pt;return n.add(Rt(new vi(.26,16,12),5223400,0,.26,0,"gloss"),Rt(new rs(.265,.04,6,20),16777215,0,.26,0,"gloss"),Rt(new rs(.265,.04,6,20).rotateY(Math.PI/2),15765424,0,.26,0,"gloss")),n}function FU(){let n=new Pt,e=new vi(.1,10,8);return n.add(Rt(new Ui(.07,.07,.6,10).rotateZ(Math.PI/2),16773584,0,.1),Rt(e,16773584,-.3,.16,.06),Rt(e,16773584,-.3,.16,-.06),Rt(e,16773584,.3,.16,.06),Rt(e,16773584,.3,.16,-.06)),n}function kU(){let n=new Pt,e=Rt(new ds(.4,.4,.4,2,.05),7258596,0,.2,0,"gloss");return e.rotation.y=.4,n.add(e),n}function UU(){let n=new Pt,e=new ri({map:AU(),transparent:!0,depthWrite:!1,toneMapped:!1}),t=new lt(new Xn(.9,.9).rotateX(-Math.PI/2),e);return t.position.y=.01,n.add(t),n}var fT={bottle:NU,pacifier:PU,duck:OU,ball:LU,bone:FU,block:kU,paw:UU};function hT(n,e){let t=new ns(new vi(1,20,12),nT(15923196),n),i=new Ht;for(let r=0;r<n;r++){let s=r/n*Math.PI*2,o=8+r*53%7,a=e+r%3*5,c=1.5+r%4*.6;i.position.set(Math.cos(s)*a,c-4,Math.sin(s)*a),i.scale.set(o,4,o),i.updateMatrix(),t.setMatrixAt(r,i.matrix)}return t.instanceMatrix.needsUpdate=!0,t}function pT(){let n=new Ui(.65,.65,.14,28).rotateX(Math.PI/2);return Rt(n,16763187,0,0,0,"metal")}var E0=[{title:"Oh no!",message:"That wasn't a lucky number. Better luck next time!",funFact:"Dogs can dream!"},{title:"So close!",message:"Add your message here.",funFact:"Santa's reindeer can fly because of magic Christmas dust. Probably."},{title:"Not this time",message:"Add your message here.",funFact:"Candy canes were first made straight, then bent into a J shape."},{title:"Keep going!",message:"Add your message here.",funFact:"Snowflakes always have six sides, no matter how wild they look."},{title:"Try again!",message:"Add your message here.",funFact:"Dogs can smell a gift from across the room. Kiki knows!"}];var BU=18,HU=13,VU={5:"dog-2",10:"dog-3",15:"dog-1"},zU=[3,7,17],S0={jackpot:{coins:5e4,gems:50},"dog-prize":{coins:2500,gems:5}},mT=(n,e,t)=>({kind:n,title:e,message:t,rewardCoins:S0[n].coins,rewardGems:S0[n].gems,isJackpot:n==="jackpot"}),GU=[n=>n.kind==="jackpot"?mT("jackpot","JACKPOT!","Santa and the baby shower you with gold!"):null,n=>n.kind==="dog-prize"?mT("dog-prize","Doggy Prize!","A good pup dug up a treasure just for you."):null],jU=n=>{let e=VU[n];return n===0?{index:n,kind:"start",label:"START"}:n===HU?{index:n,kind:"jackpot",label:"JACKPOT"}:e?{index:n,kind:"dog-prize",label:"Dog prize",dogId:e}:{index:n,kind:"normal",label:"Festive tile"}},WU=Array.from({length:BU},(n,e)=>jU(e)),x0=()=>Math.floor(Math.random()*6)+1,$U=()=>he({kind:"message"},E0[Math.floor(Math.random()*E0.length)]),fs=class n{tiles=WU;jackpotCoins=S0.jackpot.coins;coinsState=Rn(1500);gemsState=Rn(45);currentTileState=Rn(0);luckyNumbersState=Rn(zU);lastRollState=Rn(null);isRollingState=Rn(!1);activeCardState=Rn(null);coins=this.coinsState.asReadonly();gems=this.gemsState.asReadonly();currentTileIndex=this.currentTileState.asReadonly();luckyNumbers=this.luckyNumbersState.asReadonly();lastRoll=this.lastRollState.asReadonly();isRolling=this.isRollingState.asReadonly();activeCard=this.activeCardState.asReadonly();generateRoll(){let[e,t,i]=[x0(),x0(),x0()];return this.isRollingState.set(!0),{d1:e,d2:t,d3:i,values:[e,t,i],total:e+t+i}}revealRoll(e){this.lastRollState.set(e)}setCurrentTile(e){this.currentTileState.set(e)}resolveLanding(e){if(this.currentTileState.set(e),this.isRollingState.set(!1),this.luckyNumbersState().includes(e))return;let t=this.findCard(this.tiles[e]);this.coinsState.update(i=>i+(t.rewardCoins??0)),this.gemsState.update(i=>i+(t.rewardGems??0)),this.activeCardState.set(t)}dismissCard(){this.activeCardState.set(null)}findCard(e){for(let t of GU){let i=t(e);if(i)return i}return $U()}static \u0275fac=function(t){return new(t||n)};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})};var ec={girl:{url:"assets/textures/girl.png",backUrl:"assets/textures/girl-back.png",height:6.5},"dog-1":{url:"assets/textures/dog-1.png",height:4.3},"dog-2":{url:"assets/textures/dog-2.png",height:5.4},"dog-3":{url:"assets/textures/dog-3.png",height:4},jackpot:{url:"assets/textures/santa-jackpot.png",height:3},santa:{url:"assets/textures/santa-baby.png",height:3.6}},gT="dog-2",qU="assets/textures/board.jpg",XU="assets/textures/floor.jpg",YU=160,yT=13,ZU=15136734,_p=40,vT=_p*1.75,_T=.5,KU=10260352,Yl=Math.PI/4,JU=2,ET=[0,5,9,14],QU=4,xT=-.08,mo=.22,vp=2,e3=.7,t3=-1.6,n3=1.6,i3=new F(0,0,-4.6),r3=1.9,s3=.62,o3=["assets/textures/tree-1.png","assets/textures/tree-2.png"],a3=24,ST=20,c3=32,MT=.35,l3=1.6,u3=1.1,d3=.1,f3=1.2,bT=.35,h3=.5,p3=1.3,wT=8,m3=-.62,g3=.35,y3=.05,v3=2,Zl=650,TT=68,CT=32,_3=.88,E3=.42,x3=15397610,S3=.0065,M3=.9,b3=2.4,w3=1.3,DT=110,T3=new F(0,22.8,27.1),C3=new F(0,0,-6),IT=.7,D3=3.5,I3=1.8,AT=new F(0,0,1),RT=[3,4,1,6,2,5],A3=[new F(1,0,0),new F(-1,0,0),new F(0,1,0),new F(0,-1,0),new F(0,0,1),new F(0,0,-1)],NT=[15233146,7258596,9425532,16044894,15899840,16754794],R3={start:()=>5941734,normal:n=>NT[n%NT.length],"dog-prize":()=>15769675,jackpot:()=>16763187},N3={text:"START",fill:"#ffffff",stroke:"#2d6fa3",fontPx:64},M0={normal:{fill:"#ffffff",stroke:"#4a5d73"},lucky:{fill:"#ffe066",stroke:"#8a5a00"},jackpot:{fill:"#ffffff",stroke:"#b3122a"}},P3=["bottle","pacifier"],O3=["duck","ball","bone","block","paw"],L3=.7,F3=n=>((n+Math.PI)%(2*Math.PI)+2*Math.PI)%(2*Math.PI)-Math.PI,k3=(n,e,t)=>n+F3(e-n)*Math.min(t,1),U3=n=>1-(1-n)*(1-n),B3=()=>new F(Math.random()-.5,Math.random()-.5,Math.random()-.5).normalize();function PT(n){let e=n;return()=>{e=e+1831565813|0;let t=Math.imul(e^e>>>15,1|e);return t=t+Math.imul(t^t>>>7,61|t)^t,((t^t>>>14)>>>0)/4294967296}}var Ep=class n{ngZone=ae(jt);gameState=ae(fs);tiles=this.gameState.tiles;scene=new so;camera=new bn(50,1,.1,400);diceGroup=new Pt;girl=new Pt;dog=new Pt;centerpiece=new Pt;girlMover={object:this.girl,yaw:0,moving:!1};dogMover={object:this.dog,yaw:0,moving:!1};billboards=[];spinners=[];tasks=new Set;cameraTarget=new F;scratch=new F;tileCenters=[];girlStands=[];dogStands=[];lights=[];renderer;generation=0;envTarget;skyTexture;goldLight;boardTop;floor;snow;dice=[];diceShadows=[];rafId=0;lastTime=0;elapsed=0;cameraZoom=1;girlTileIndex=0;tileDecorators={start:(e,t)=>{this.addFlatText(N3,t,2.8),this.addWreath(e.index)},normal:()=>{},"dog-prize":(e,t)=>{e.dogId===gT?this.addProp("paw",e.index):this.addSeatedDog(e,t)},jackpot:(e,t)=>this.addJackpotCoin(t)};init(e){if(this.renderer)return;let t=new pp({canvas:e,antialias:!0,powerPreference:"high-performance"});t.shadowMap.enabled=!0,t.shadowMap.type=ao,t.toneMapping=Ll,t.toneMappingExposure=_3,this.renderer=t,this.buildScene(t),this.resize(e.clientWidth,e.clientHeight),this.snapCamera(),this.loadBoardTexture(),this.loadFloorTexture(),this.ngZone.runOutsideAngular(()=>{this.lastTime=performance.now(),this.rafId=requestAnimationFrame(this.tick)})}resize(e,t){let i=this.renderer;!i||e===0||t===0||(i.setPixelRatio(Math.min(window.devicePixelRatio||1,v3)),i.setSize(e,t,!1),this.camera.aspect=e/t,this.camera.updateProjectionMatrix(),this.cameraZoom=Math.min(Math.max(1,.75/this.camera.aspect),I3),this.layoutDice())}async rollDice(e){this.diceGroup.visible=!0;let t=this.dice.map(()=>({axis:B3(),speed:12+Math.random()*10})),i=0;await this.animate(o=>{i+=o;let a=Math.min(i/f3,1);return this.dice.forEach((c,l)=>{c.rotateOnWorldAxis(t[l].axis,t[l].speed*o),c.position.y=Math.sin(a*Math.PI)*.9}),this.updateDiceShadows(),a>=1});let r=this.dice.map(o=>o.quaternion.clone()),s=e.values.map(o=>this.faceQuaternion(o));i=0,await this.animate(o=>{i+=o;let a=U3(Math.min(i/bT,1));return this.dice.forEach((c,l)=>c.quaternion.slerpQuaternions(r[l],s[l],a)),this.updateDiceShadows(),i>=bT}),await this.wait(h3)}async moveGirl(e,t){this.diceGroup.visible=!1,this.girlMover.moving=!0;for(let i=0;i<e;i++){let r=this.girlTileIndex,s=(r+1)%this.tiles.length;await Promise.all([this.hop(this.girlMover,this.girlStands[r],this.girlStands[s]),this.hop(this.dogMover,this.dogStands[r],this.dogStands[s],d3,u3)]),this.girlTileIndex=s,this.ngZone.run(()=>t?.(s))}return this.girlMover.moving=!1,this.girlTileIndex}dispose(){cancelAnimationFrame(this.rafId),this.rafId=0,this.tasks.clear();for(let e of this.lights)e.shadow.dispose();this.lights.length=0,this.goldLight=void 0,rT(this.scene),this.skyTexture?.dispose(),this.skyTexture=void 0,this.envTarget?.dispose(),this.envTarget=void 0,this.scene.background=null,this.scene.environment=null,this.scene.fog=null,this.scene.clear(),this.camera.clear(),this.diceGroup.clear(),this.girl.clear(),this.dog.clear(),this.centerpiece.clear(),this.boardTop=void 0,this.floor=void 0,this.generation++;for(let e of this.billboards)e.back?.dispose();this.billboards.length=0,this.spinners.length=0,this.tileCenters.length=0,this.girlStands.length=0,this.dogStands.length=0,this.dice=[],this.diceShadows=[],this.snow=void 0,this.girlTileIndex=0,this.girlMover.yaw=0,this.girlMover.moving=!1,this.dogMover.yaw=0,iT(),this.renderer?.dispose(),this.renderer?.forceContextLoss(),this.renderer=void 0}tick=e=>{if(!this.renderer)return;this.rafId=requestAnimationFrame(this.tick);let t=Math.min(Math.max((e-this.lastTime)/1e3,0),y3);this.lastTime=e,this.elapsed+=t,this.runTasks(t),this.updateAmbient(t),this.updateCamera(1-Math.exp(-t*D3)),this.renderer.render(this.scene,this.camera)};animate(e){return new Promise(t=>{this.tasks.add({update:e,resolve:()=>this.ngZone.run(t)})})}wait(e){let t=0;return this.animate(i=>(t+=i)>=e)}runTasks(e){for(let t of this.tasks)t.update(e)&&(this.tasks.delete(t),t.resolve())}hop(e,t,i,r=0,s=l3){let o=Math.atan2(i.x-t.x,i.z-t.z),a=-r/MT;return this.animate(c=>(a=Math.min(a+c/MT,1),a<0?!1:(e.object.position.lerpVectors(t,i,a),e.object.position.y+=Math.sin(a*Math.PI)*s,e.yaw=k3(e.yaw,o,c*14),e.object.rotation.y=e.yaw,a>=1)))}updateAmbient(e){this.updateSnow(e);for(let t of this.billboards){t.card.rotation.y=-t.holder.rotation.y;let{mover:i,front:r,back:s,material:o}=t;!i||!r||!s||(o.map=i.moving&&Math.cos(i.yaw)<0?s:r)}for(let t of this.spinners)t.rotation.y+=e*2;this.goldLight&&(this.goldLight.intensity=DT+Math.sin(this.elapsed*3.1)*8+Math.sin(this.elapsed*7.3)*5)}updateSnow(e){let t=this.snow;if(!t)return;let i=t.positions.array;for(let r=0;r<Zl;r++){let s=r*3,o=s+1;i[o]-=t.speeds[r]*e,i[s]+=Math.sin(this.elapsed*.7+t.phases[r])*.35*e,i[o]<0&&(i[o]=CT)}t.positions.needsUpdate=!0}updateCamera(e){this.scratch.copy(this.girl.position).multiplyScalar(IT),this.cameraTarget.lerp(this.scratch,e),this.camera.position.copy(this.cameraTarget).addScaledVector(T3,this.cameraZoom),this.camera.lookAt(this.scratch.copy(this.cameraTarget).add(C3))}snapCamera(){this.cameraTarget.copy(this.girl.position).multiplyScalar(IT),this.updateCamera(1)}buildScene(e){this.buildEnvironment(e),this.buildLights(),this.scene.add(this.camera),this.buildGround(),this.buildTiles(),this.buildCenterpiece(),this.buildCompanions(),this.buildScenery(),this.buildDice(),this.buildSnow()}buildEnvironment(e){let t=new Ka(e),i=new yp;this.envTarget=t.fromScene(i,.04),i.dispose(),t.dispose(),this.scene.environment=this.envTarget.texture,this.scene.environmentIntensity=E3,this.skyTexture=sT(),this.scene.background=this.skyTexture,this.scene.fog=new yl(x3,S3)}buildLights(){let e=new Rl(13624319,16183270,M3),t=new Ga(16769976,b3);t.position.set(16,28,12),t.castShadow=!0,t.shadow.mapSize.set(4096,4096),t.shadow.camera.left=-40,t.shadow.camera.right=40,t.shadow.camera.top=36,t.shadow.camera.bottom=-36,t.shadow.camera.near=1,t.shadow.camera.far=90,t.shadow.bias=-4e-4,t.shadow.normalBias=.03,t.shadow.radius=3;let i=new Ga(10406143,w3);i.position.set(-16,14,-24);let r=new cs(16761446,DT,24,2);r.position.set(0,7,-3.2);let s=new cs(16738906,24,18,2);s.position.set(-8,5,6),this.goldLight=r,this.lights.push(t,i,r,s),this.scene.add(e,t,i,r,s)}buildGround(){let e=new si({color:15923196,roughness:.9,metalness:0}),t=new lt(new Cl(YU,64).rotateX(-Math.PI/2),e);t.position.y=-.5,t.receiveShadow=!0,this.floor=e;let i=new si({color:14412019,roughness:.85,metalness:0}),r=new si({color:KU,roughness:.9,metalness:0}),s=new lt(new qn(_p,_T,_p),[r,r,i,r,r,r]);s.position.y=-_T/2,s.rotation.y=-Yl,s.receiveShadow=!0,this.boardTop=i;let o=new lt(new Xn(vT,vT).rotateX(-Math.PI/2),new ri({map:cT(),transparent:!0,depthWrite:!1,toneMapped:!1,fog:!1}));o.rotation.y=-Yl,o.position.set(0,-.49,2),this.scene.add(t,o,s,hT(14,105))}layoutTileCenters(){let e=_p/2-JU,t=[[e,e],[-e,e],[-e,-e],[e,-e]],i=Math.cos(Yl),r=Math.sin(Yl);ET.forEach((s,o)=>{let a=ET[o+1]??this.tiles.length,[c,l]=t[o],[u,d]=t[(o+1)%4];for(let f=s;f<a;f++){let h=(f-s)/(a-s),g=c+(u-c)*h,E=l+(d-l)*h;this.tileCenters[f]=new F(g*i-E*r,0,g*r+E*i)}})}buildTiles(){let e=this.pickTileItems();this.layoutTileCenters();for(let t of this.tiles){let i=this.tileCenters[t.index],r=uT(t.kind,R3[t.kind](t.index),QU,mo-xT);r.position.set(i.x,xT,i.z),r.rotation.y=-Yl,this.scene.add(r);let s=this.tangentAt(t.index);this.girlStands[t.index]=i.clone().addScaledVector(s,e3).setY(mo),this.dogStands[t.index]=i.clone().addScaledVector(s,t3).setY(mo),t.kind!=="start"&&this.addNumber(t,i);let o=e.get(t.index);o&&this.addProp(o,t.index),this.tileDecorators[t.kind](t,i)}}buildCenterpiece(){let e=this.createCard(ec.santa);e.position.set(0,ec.jackpot.height*s3,.1),this.centerpiece.add(this.createCard(ec.jackpot,4.6),e),this.centerpiece.position.copy(i3),this.centerpiece.scale.setScalar(r3),this.scene.add(this.centerpiece)}createCard(e,t=0,i){let r=new Pt,s=new ri({transparent:!0,alphaTest:.05,side:ai}),o=new lt(new Xn(1,1).translate(0,.5,0),s);if(o.visible=!1,t>0){let c=new lt(new Xn(t,t*.5).rotateX(-Math.PI/2),new ri({map:_0(),transparent:!0,depthWrite:!1,toneMapped:!1,fog:!1}));c.position.y=.02,r.add(c)}r.add(o);let a=i&&he({card:o,material:s},i);return a&&this.billboards.push(a),this.loadCardTextures(o,s,e,a),r}buildCompanions(){let e=this.girlStands[0],t=Math.atan2(this.girlStands[1].x-e.x,this.girlStands[1].z-e.z);this.girl.add(this.createCard(ec.girl,1.6,{holder:this.girl,mover:this.girlMover})),this.girl.position.copy(e),this.girlMover.yaw=this.girl.rotation.y=t,this.dog.add(this.createCard(ec[gT],2.2,{holder:this.dog})),this.dog.position.copy(this.dogStands[0]),this.dogMover.yaw=this.dog.rotation.y=t,this.scene.add(this.girl,this.dog)}buildScenery(){this.addForest()}async addForest(){let e=await Promise.all(o3.map(s=>this.loadTexture(s)));if(e.some(s=>!s)){e.forEach(s=>s?.dispose());return}let t=new Xn(1,1).translate(0,.5,0),i=e.map(s=>new ri({map:s,alphaTest:.5,alphaToCoverage:!0,side:ai})),r=PT(1225);for(let s=0;s<a3;s++){let o=Math.PI-.3+r()*(Math.PI+.6),a=38+r()*26,c=Math.floor(r()*i.length),{width:l,height:u}=e[c]?.image,d=ST+r()*(c3-ST),f=new lt(t,i[c]);f.scale.set(d*l/u,d,1),f.position.set(Math.cos(o)*a,-.45,Math.sin(o)*a*.85),this.scene.add(f)}}buildDice(){let e=new ds(1,1,1,4,.14),t=RT.map(s=>new si({map:aT(s),roughness:.35,metalness:0})),i=_0(),r=new Xn(1.7,1.7);this.dice=[-1,0,1].map(s=>{let o=new lt(e,t);return o.position.x=s*p3,o}),this.diceShadows=this.dice.map(s=>{let o=new ri({map:i,transparent:!0,depthWrite:!1,toneMapped:!1,fog:!1}),a=new lt(r,o);return a.rotation.x=-1,a.position.set(s.position.x,m3,0),a}),this.diceGroup.add(...this.diceShadows,...this.dice),this.diceGroup.visible=!1,this.camera.add(this.diceGroup),this.updateDiceShadows()}updateDiceShadows(){this.dice.forEach((e,t)=>{let i=this.diceShadows[t],r=Math.max(e.position.y,0);i.position.x=e.position.x,i.scale.setScalar(Math.max(1-r*.35,.4)),i.material.opacity=Math.max(g3-r*.25,.05)})}layoutDice(){let e=this.camera.aspect,t=wT*Math.tan(i0.degToRad(this.camera.fov/2))*e,i=e>1.2?-t*.62:0;this.diceGroup.position.set(i,.8,-wT),this.diceGroup.scale.setScalar(Math.min(1,e*1.9))}buildSnow(){let e=new ni(new Float32Array(Zl*3),3),t=new Float32Array(Zl),i=new Float32Array(Zl);for(let a=0;a<Zl;a++)e.setXYZ(a,(Math.random()-.5)*2*TT,Math.random()*CT,(Math.random()-.5)*2*TT),t[a]=.7+Math.random()*1.1,i[a]=Math.random()*Math.PI*2;let r=new Ln;r.setAttribute("position",e);let s=new Ba({map:lT(),size:.6,transparent:!0,opacity:.9,depthWrite:!1}),o=new oo(r,s);o.frustumCulled=!1,this.scene.add(o),this.snow={points:o,positions:e,speeds:t,phases:i}}pickTileItems(){let e=PT(2027),t=[...O3].sort(()=>e()-.5),i=[...P3,...t],r=new Map;for(let s of this.tiles)s.kind!=="normal"||e()>L3||r.set(s.index,i[r.size%i.length]);return r}addNumber(e,t){let i=this.gameState.luckyNumbers().includes(e.index),r=e.kind==="jackpot"?M0.jackpot:i?M0.lucky:M0.normal;this.addFlatText(he({text:String(e.index),fontPx:120},r),t,1.7)}addFlatText(e,t,i){let r=new ri({map:oT(e),transparent:!0,depthWrite:!1,toneMapped:!1}),s=new lt(new Xn(i,i).rotateX(-Math.PI/2),r);s.position.set(t.x,mo+.01,t.z),this.scene.add(s)}addProp(e,t){let i=fT[e]();i.position.copy(this.inwardSide(t)).setY(mo),i.scale.setScalar(vp),i.rotation.y=t*1.7%Math.PI,this.scene.add(i)}addWreath(e){let t=dT();t.scale.setScalar(.45*vp),t.position.copy(this.inwardSide(e)).setY(mo),this.scene.add(t)}inwardSide(e){let t=this.tileCenters[e],i=this.tangentAt(e),r=new F(-i.z,0,i.x);return r.dot(t)>0&&r.negate(),t.clone().addScaledVector(r,n3)}addSeatedDog(e,t){let i=e.dogId;if(!i)return;let r=new Pt;r.add(this.createCard(ec[i],2.2,{holder:r}));let s=this.scratch.copy(t).setY(0).normalize();r.position.copy(t).addScaledVector(s,1).setY(mo),r.rotation.y=Math.atan2(-s.x,-s.z),this.scene.add(r)}addJackpotCoin(e){let t=pT();t.position.set(e.x,1.5*vp,e.z),t.scale.setScalar(vp),this.spinners.push(t),this.scene.add(t)}async loadBoardTexture(){let e=this.boardTop;if(e)try{let t=await new Va().loadAsync(qU);if(this.boardTop!==e){t.dispose();return}t.colorSpace=sn,t.anisotropy=this.renderer?.capabilities.getMaxAnisotropy()??1,e.color.set(16777215),e.map=t,e.needsUpdate=!0}catch{}}async loadFloorTexture(){let e=this.floor,t=await this.loadTexture(XU);if(!t||this.floor!==e||!e){t?.dispose();return}t.wrapS=t.wrapT=Na,t.repeat.set(yT,yT),e.color.set(ZU),e.map=t,e.needsUpdate=!0}async loadTexture(e){let t=this.generation;try{let i=await new Va().loadAsync(e);if(this.generation!==t){i.dispose();return}return i.colorSpace=sn,i.anisotropy=this.renderer?.capabilities.getMaxAnisotropy()??1,i}catch{return}}async loadCardTextures(e,t,i,r){let[s,o]=await Promise.all([this.loadTexture(i.url),i.backUrl?this.loadTexture(i.backUrl):void 0]);if(!s){o?.dispose();return}let{width:a,height:c}=s.image;e.scale.set(i.height*a/c,i.height,1),t.map=s,t.needsUpdate=!0,e.visible=!0,r&&(r.front=s,r.back=o)}tangentAt(e){let t=this.tiles.length,i=this.tileCenters[(e+1)%t],r=this.tileCenters[(e-1+t)%t];return i.clone().sub(r).setY(0).normalize()}faceQuaternion(e){let t=A3[RT.indexOf(e)],i=new $n().setFromUnitVectors(t,AT),r=new $n().setFromAxisAngle(AT,(Math.random()-.5)*.3);return new $n().setFromEuler(new yi(-.25,(Math.random()-.5)*.3,0)).multiply(r).multiply(i)}static \u0275fac=function(t){return new(t||n)};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})};var H3=["boardCanvas"],xp=class n{gameState=ae(fs);boardScene=ae(Ep);ngZone=ae(jt);canvasRef=kS.required("boardCanvas");resizeObserver;rollDisabled=Uc(()=>this.gameState.isRolling()||this.gameState.activeCard()!==null);ngAfterViewInit(){let e=this.canvasRef().nativeElement;this.boardScene.init(e),this.observeResize(e)}ngOnDestroy(){this.resizeObserver?.disconnect(),this.resizeObserver=void 0,this.boardScene.dispose()}async rollDice(){if(this.rollDisabled())return;let e=this.gameState.generateRoll();await this.boardScene.rollDice(e),this.gameState.revealRoll(e);let t=await this.boardScene.moveGirl(e.total,i=>this.gameState.setCurrentTile(i));this.gameState.resolveLanding(t)}observeResize(e){this.ngZone.runOutsideAngular(()=>{this.resizeObserver=new ResizeObserver(([t])=>{let{width:i,height:r}=t.contentRect;i===0||r===0||this.boardScene.resize(i,r)}),this.resizeObserver.observe(e)})}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=yr({type:n,selectors:[["app-game-board"]],viewQuery:function(t,i){t&1&&zd(i.canvasRef,H3,5),t&2&&Yg()},decls:8,vars:2,consts:[["boardCanvas",""],["aria-label","Kiki's World game board",1,"board-canvas"],[1,"hud"],["type","button",1,"roll-button",3,"click","disabled"],["aria-hidden","true"],["src","assets/textures/baby-icon.png","width","32","height","32","alt","",1,"baby-icon"]],template:function(t,i){t&1&&(Ys(0,"canvas",1,0),Nn(2,"div",2)(3,"button",3),Ko("click",function(){return i.rollDice()}),Nn(4,"span",4),Qn(5,"\u{1F43E}"),jn(),Qn(6),Ys(7,"img",5),jn()()),t&2&&(Gn(3),Vd("disabled",i.rollDisabled()),Gn(3),Wr(" ",i.gameState.isRolling()?"ROLLING\u2026":"ROLL DICE!"," "))},styles:["[_nghost-%COMP%]{position:fixed;inset:0;display:block;overflow:hidden;background:#b9e0d6;touch-action:none;user-select:none;-webkit-user-select:none;-webkit-tap-highlight-color:transparent}.board-canvas[_ngcontent-%COMP%]{position:absolute;inset:0;width:100%;height:100%;display:block;outline:none}.hud[_ngcontent-%COMP%]{position:absolute;inset:0;padding:env(safe-area-inset-top) env(safe-area-inset-right) env(safe-area-inset-bottom) env(safe-area-inset-left);pointer-events:none;color:#fff;font-family:Trebuchet MS,system-ui,-apple-system,sans-serif}.roll-button[_ngcontent-%COMP%]{position:absolute;left:50%;bottom:max(16px,env(safe-area-inset-bottom));transform:translate(-50%);pointer-events:auto;display:flex;align-items:center;justify-content:center;gap:10px;width:min(86%,340px);min-height:60px;border:0;border-radius:18px;background:linear-gradient(180deg,#6f93ad,#4d7390);color:#fff;font-family:inherit;font-size:1.5rem;font-weight:800;letter-spacing:.03em;text-shadow:0 2px 0 rgb(0 0 0 / .3);box-shadow:0 5px #34546b,0 10px 20px #0000004d;cursor:pointer;transition:filter .2s ease}.baby-icon[_ngcontent-%COMP%]{flex:none;width:1.4em;height:1.4em;max-height:100%;object-fit:contain}.roll-button[_ngcontent-%COMP%]:active:not(:disabled){filter:brightness(1.1)}.roll-button[_ngcontent-%COMP%]:disabled{filter:grayscale(.7) brightness(.85);cursor:not-allowed}@media(orientation:landscape){.roll-button[_ngcontent-%COMP%]{left:4%;bottom:18%;width:240px;transform:rotate(-12deg)}}"]})};var b0={};(function n(e,t,i,r){var s=!!(e.Worker&&e.Blob&&e.Promise&&e.OffscreenCanvas&&e.OffscreenCanvasRenderingContext2D&&e.HTMLCanvasElement&&e.HTMLCanvasElement.prototype.transferControlToOffscreen&&e.URL&&e.URL.createObjectURL),o=typeof Path2D=="function"&&typeof DOMMatrix=="function",a=(function(){if(!e.OffscreenCanvas)return!1;try{var C=new OffscreenCanvas(1,1),w=C.getContext("2d");w.fillRect(0,0,1,1);var ee=C.transferToImageBitmap();w.createPattern(ee,"no-repeat")}catch{return!1}return!0})();function c(){}function l(C){var w=t.exports.Promise,ee=w!==void 0?w:e.Promise;return typeof ee=="function"?new ee(C):(C(c,c),null)}var u=(function(C,w){return{transform:function(ee){if(C)return ee;if(w.has(ee))return w.get(ee);var le=new OffscreenCanvas(ee.width,ee.height),H=le.getContext("2d");return H.drawImage(ee,0,0),w.set(ee,le),le},clear:function(){w.clear()}}})(a,new Map),d=(function(){var C=Math.floor(16.666666666666668),w,ee,le={},H=0;return typeof requestAnimationFrame=="function"&&typeof cancelAnimationFrame=="function"?(w=function(te){var ie=Math.random();return le[ie]=requestAnimationFrame(function re(ne){H===ne||H+C-1<ne?(H=ne,delete le[ie],te()):le[ie]=requestAnimationFrame(re)}),ie},ee=function(te){le[te]&&cancelAnimationFrame(le[te])}):(w=function(te){return setTimeout(te,C)},ee=function(te){return clearTimeout(te)}),{frame:w,cancel:ee}})(),f=(function(){var C,w,ee={};function le(H){function te(ie,re){H.postMessage({options:ie||{},callback:re})}H.init=function(re){var ne=re.transferControlToOffscreen();H.postMessage({canvas:ne},[ne])},H.fire=function(re,ne,be){if(w)return te(re,null),w;var $e=Math.random().toString(36).slice(2);return w=l(function(Ee){function Oe(ze){ze.data.callback===$e&&(delete ee[$e],H.removeEventListener("message",Oe),w=null,u.clear(),be(),Ee())}H.addEventListener("message",Oe),te(re,$e),ee[$e]=Oe.bind(null,{data:{callback:$e}})}),w},H.reset=function(){H.postMessage({reset:!0});for(var re in ee)ee[re](),delete ee[re]}}return function(){if(C)return C;if(!i&&s){var H=["var CONFETTI, SIZE = {}, module = {};","("+n.toString()+")(this, module, true, SIZE);","onmessage = function(msg) {","  if (msg.data.options) {","    CONFETTI(msg.data.options).then(function () {","      if (msg.data.callback) {","        postMessage({ callback: msg.data.callback });","      }","    });","  } else if (msg.data.reset) {","    CONFETTI && CONFETTI.reset();","  } else if (msg.data.resize) {","    SIZE.width = msg.data.resize.width;","    SIZE.height = msg.data.resize.height;","  } else if (msg.data.canvas) {","    SIZE.width = msg.data.canvas.width;","    SIZE.height = msg.data.canvas.height;","    CONFETTI = module.exports.create(msg.data.canvas);","  }","}"].join(`
`);try{C=new Worker(URL.createObjectURL(new Blob([H])))}catch(te){return typeof console<"u"&&typeof console.warn=="function"&&console.warn("\u{1F38A} Could not load worker",te),null}le(C)}return C}})(),h={particleCount:50,angle:90,spread:45,startVelocity:45,decay:.9,gravity:1,drift:0,ticks:200,x:.5,y:.5,shapes:["square","circle"],zIndex:100,colors:["#26ccff","#a25afd","#ff5e7e","#88ff5a","#fcff42","#ffa62d","#ff36ff"],disableForReducedMotion:!1,scalar:1};function g(C,w){return w?w(C):C}function E(C){return C!=null}function p(C,w,ee){return g(C&&E(C[w])?C[w]:h[w],ee)}function m(C){return C<0?0:Math.floor(C)}function x(C,w){return Math.floor(Math.random()*(w-C))+C}function I(C){return parseInt(C,16)}function M(C){return C.map(D)}function D(C){var w=String(C).replace(/[^0-9a-f]/gi,"");return w.length<6&&(w=w[0]+w[0]+w[1]+w[1]+w[2]+w[2]),{r:I(w.substring(0,2)),g:I(w.substring(2,4)),b:I(w.substring(4,6))}}function T(C){var w=p(C,"origin",Object);return w.x=p(w,"x",Number),w.y=p(w,"y",Number),w}function y(C){C.width=document.documentElement.clientWidth,C.height=document.documentElement.clientHeight}function S(C){var w=C.getBoundingClientRect();C.width=w.width,C.height=w.height}function k(C){var w=document.createElement("canvas");return w.style.position="fixed",w.style.top="0px",w.style.left="0px",w.style.pointerEvents="none",w.style.zIndex=C,w}function P(C,w,ee,le,H,te,ie,re,ne){C.save(),C.translate(w,ee),C.rotate(te),C.scale(le,H),C.arc(0,0,1,ie,re,ne),C.restore()}function L(C){var w=C.angle*(Math.PI/180),ee=C.spread*(Math.PI/180);return{x:C.x,y:C.y,wobble:Math.random()*10,wobbleSpeed:Math.min(.11,Math.random()*.1+.05),velocity:C.startVelocity*.5+Math.random()*C.startVelocity,angle2D:-w+(.5*ee-Math.random()*ee),tiltAngle:(Math.random()*(.75-.25)+.25)*Math.PI,color:C.color,shape:C.shape,tick:0,totalTicks:C.ticks,decay:C.decay,drift:C.drift,random:Math.random()+2,tiltSin:0,tiltCos:0,wobbleX:0,wobbleY:0,gravity:C.gravity*3,ovalScalar:.6,scalar:C.scalar,flat:C.flat}}function U(C,w){w.x+=Math.cos(w.angle2D)*w.velocity+w.drift,w.y+=Math.sin(w.angle2D)*w.velocity+w.gravity,w.velocity*=w.decay,w.flat?(w.wobble=0,w.wobbleX=w.x+10*w.scalar,w.wobbleY=w.y+10*w.scalar,w.tiltSin=0,w.tiltCos=0,w.random=1):(w.wobble+=w.wobbleSpeed,w.wobbleX=w.x+10*w.scalar*Math.cos(w.wobble),w.wobbleY=w.y+10*w.scalar*Math.sin(w.wobble),w.tiltAngle+=.1,w.tiltSin=Math.sin(w.tiltAngle),w.tiltCos=Math.cos(w.tiltAngle),w.random=Math.random()+2);var ee=w.tick++/w.totalTicks,le=w.x+w.random*w.tiltCos,H=w.y+w.random*w.tiltSin,te=w.wobbleX+w.random*w.tiltCos,ie=w.wobbleY+w.random*w.tiltSin;if(C.fillStyle="rgba("+w.color.r+", "+w.color.g+", "+w.color.b+", "+(1-ee)+")",C.beginPath(),o&&w.shape.type==="path"&&typeof w.shape.path=="string"&&Array.isArray(w.shape.matrix))C.fill(G(w.shape.path,w.shape.matrix,w.x,w.y,Math.abs(te-le)*.1,Math.abs(ie-H)*.1,Math.PI/10*w.wobble));else if(w.shape.type==="bitmap"){var re=Math.PI/10*w.wobble,ne=Math.abs(te-le)*.1,be=Math.abs(ie-H)*.1,$e=w.shape.bitmap.width*w.scalar,Ee=w.shape.bitmap.height*w.scalar,Oe=new DOMMatrix([Math.cos(re)*ne,Math.sin(re)*ne,-Math.sin(re)*be,Math.cos(re)*be,w.x,w.y]);Oe.multiplySelf(new DOMMatrix(w.shape.matrix));var ze=C.createPattern(u.transform(w.shape.bitmap),"no-repeat");ze.setTransform(Oe),C.globalAlpha=1-ee,C.fillStyle=ze,C.fillRect(w.x-$e/2,w.y-Ee/2,$e,Ee),C.globalAlpha=1}else if(w.shape==="circle")C.ellipse?C.ellipse(w.x,w.y,Math.abs(te-le)*w.ovalScalar,Math.abs(ie-H)*w.ovalScalar,Math.PI/10*w.wobble,0,2*Math.PI):P(C,w.x,w.y,Math.abs(te-le)*w.ovalScalar,Math.abs(ie-H)*w.ovalScalar,Math.PI/10*w.wobble,0,2*Math.PI);else if(w.shape==="star")for(var we=Math.PI/2*3,ft=4*w.scalar,ht=8*w.scalar,Dt=w.x,ut=w.y,Kt=5,Et=Math.PI/Kt;Kt--;)Dt=w.x+Math.cos(we)*ht,ut=w.y+Math.sin(we)*ht,C.lineTo(Dt,ut),we+=Et,Dt=w.x+Math.cos(we)*ft,ut=w.y+Math.sin(we)*ft,C.lineTo(Dt,ut),we+=Et;else C.moveTo(Math.floor(w.x),Math.floor(w.y)),C.lineTo(Math.floor(w.wobbleX),Math.floor(H)),C.lineTo(Math.floor(te),Math.floor(ie)),C.lineTo(Math.floor(le),Math.floor(w.wobbleY));return C.closePath(),C.fill(),w.tick<w.totalTicks}function $(C,w,ee,le,H){var te=w.slice(),ie=C.getContext("2d"),re,ne,be=l(function($e){function Ee(){re=ne=null,ie.clearRect(0,0,le.width,le.height),u.clear(),H(),$e()}function Oe(){i&&!(le.width===r.width&&le.height===r.height)&&(le.width=C.width=r.width,le.height=C.height=r.height),!le.width&&!le.height&&(ee(C),le.width=C.width,le.height=C.height),ie.clearRect(0,0,le.width,le.height),te=te.filter(function(ze){return U(ie,ze)}),te.length?re=d.frame(Oe):Ee()}re=d.frame(Oe),ne=Ee});return{addFettis:function($e){return te=te.concat($e),be},canvas:C,promise:be,reset:function(){re&&d.cancel(re),ne&&ne()}}}function N(C,w){var ee=!C,le=!!p(w||{},"resize"),H=!1,te=p(w,"disableForReducedMotion",Boolean),ie=s&&!!p(w||{},"useWorker"),re=ie?f():null,ne=ee?y:S,be=C&&re?!!C.__confetti_initialized:!1,$e=typeof matchMedia=="function"&&matchMedia("(prefers-reduced-motion)").matches,Ee;function Oe(we,ft,ht){for(var Dt=p(we,"particleCount",m),ut=p(we,"angle",Number),Kt=p(we,"spread",Number),Et=p(we,"startVelocity",Number),Fn=p(we,"decay",Number),kn=p(we,"gravity",Number),Un=p(we,"drift",Number),O=p(we,"colors",M),Bn=p(we,"ticks",Number),Tt=p(we,"shapes"),It=p(we,"scalar"),_e=!!p(we,"flat"),Ut=T(we),Ne=Dt,Ue=[],b=C.width*Ut.x,v=C.height*Ut.y;Ne--;)Ue.push(L({x:b,y:v,angle:ut,spread:Kt,startVelocity:Et,color:O[Ne%O.length],shape:Tt[x(0,Tt.length)],ticks:Bn,decay:Fn,gravity:kn,drift:Un,scalar:It,flat:_e}));return Ee?Ee.addFettis(Ue):(Ee=$(C,Ue,ne,ft,ht),Ee.promise)}function ze(we){var ft=te||p(we,"disableForReducedMotion",Boolean),ht=p(we,"zIndex",Number);if(ft&&$e)return l(function(Et){Et()});ee&&Ee?C=Ee.canvas:ee&&!C&&(C=k(ht),document.body.appendChild(C)),le&&!be&&ne(C);var Dt={width:C.width,height:C.height};re&&!be&&re.init(C),be=!0,re&&(C.__confetti_initialized=!0);function ut(){if(re){var Et={getBoundingClientRect:function(){if(!ee)return C.getBoundingClientRect()}};ne(Et),re.postMessage({resize:{width:Et.width,height:Et.height}});return}Dt.width=Dt.height=null}function Kt(){Ee=null,le&&(H=!1,e.removeEventListener("resize",ut)),ee&&C&&(document.body.contains(C)&&document.body.removeChild(C),C=null,be=!1)}return le&&!H&&(H=!0,e.addEventListener("resize",ut,!1)),re?re.fire(we,Dt,Kt):Oe(we,Dt,Kt)}return ze.reset=function(){re&&re.reset(),Ee&&Ee.reset()},ze}var j;function Z(){return j||(j=N(null,{useWorker:!0,resize:!0})),j}function G(C,w,ee,le,H,te,ie){var re=new Path2D(C),ne=new Path2D;ne.addPath(re,new DOMMatrix(w));var be=new Path2D;return be.addPath(ne,new DOMMatrix([Math.cos(ie)*H,Math.sin(ie)*H,-Math.sin(ie)*te,Math.cos(ie)*te,ee,le])),be}function se(C){if(!o)throw new Error("path confetti are not supported in this browser");var w,ee;typeof C=="string"?w=C:(w=C.path,ee=C.matrix);var le=new Path2D(w),H=document.createElement("canvas"),te=H.getContext("2d");if(!ee){for(var ie=1e3,re=ie,ne=ie,be=0,$e=0,Ee,Oe,ze=0;ze<ie;ze+=2)for(var we=0;we<ie;we+=2)te.isPointInPath(le,ze,we,"nonzero")&&(re=Math.min(re,ze),ne=Math.min(ne,we),be=Math.max(be,ze),$e=Math.max($e,we));Ee=be-re,Oe=$e-ne;var ft=10,ht=Math.min(ft/Ee,ft/Oe);ee=[ht,0,0,ht,-Math.round(Ee/2+re)*ht,-Math.round(Oe/2+ne)*ht]}return{type:"path",path:w,matrix:ee}}function q(C){var w,ee=1,le="#000000",H='"Apple Color Emoji", "Segoe UI Emoji", "Segoe UI Symbol", "Noto Color Emoji", "EmojiOne Color", "Android Emoji", "Twemoji Mozilla", "system emoji", sans-serif';typeof C=="string"?w=C:(w=C.text,ee="scalar"in C?C.scalar:ee,H="fontFamily"in C?C.fontFamily:H,le="color"in C?C.color:le);var te=10*ee,ie=""+te+"px "+H,re=new OffscreenCanvas(te,te),ne=re.getContext("2d");ne.font=ie;var be=ne.measureText(w),$e=Math.ceil(be.actualBoundingBoxRight+be.actualBoundingBoxLeft),Ee=Math.ceil(be.actualBoundingBoxAscent+be.actualBoundingBoxDescent),Oe=2,ze=be.actualBoundingBoxLeft+Oe,we=be.actualBoundingBoxAscent+Oe;$e+=Oe+Oe,Ee+=Oe+Oe,re=new OffscreenCanvas($e,Ee),ne=re.getContext("2d"),ne.font=ie,ne.fillStyle=le,ne.fillText(w,ze,we);var ft=1/ee;return{type:"bitmap",bitmap:re.transferToImageBitmap(),matrix:[ft,0,0,ft,-$e*ft/2,-Ee*ft/2]}}t.exports=function(){return Z().apply(this,arguments)},t.exports.reset=function(){Z().reset()},t.exports.create=N,t.exports.shapeFromPath=se,t.exports.shapeFromText=q})((function(){return typeof window<"u"?window:typeof self<"u"?self:this||{}})(),b0,!1);var w0=b0.exports,Dee=b0.exports.create;function V3(n,e){if(n&1&&(Nn(0,"p",5),Qn(1,"Read a fun fact:"),Ys(2,"br"),Nn(3,"strong"),Qn(4),jn()()),n&2){let t=Jo();Gn(4),Qo(t.funFact)}}function z3(n,e){if(n&1&&(Nn(0,"div",6),Qn(1),jd(2,"number"),jn()),n&2){let t=Jo();Gn(),Wr("+",Wd(2,1,t.rewardCoins)," \u{1FA99}")}}function G3(n,e){if(n&1&&(Nn(0,"div",7),Qn(1),jd(2,"number"),jn()),n&2){let t=Jo();Gn(),Wr("+",Wd(2,1,t.rewardGems)," \u{1F48E}")}}function j3(n,e){if(n&1){let t=Xg();Nn(0,"div",0)(1,"section",1)(2,"div",2),Qn(3,"\u{1F380}"),jn(),Nn(4,"h2",3),Qn(5),jn(),Nn(6,"p",4),Qn(7),jn(),Xo(8,V3,5,1,"p",5),Xo(9,z3,3,3,"div",6),Xo(10,G3,3,3,"div",7),Nn(11,"button",8),Ko("click",function(){Ku(t);let r=Jo();return Ju(r.gameState.dismissCard())}),Qn(12,"Continue"),jn()()()}if(n&2){let t=e;Gn(),Gd("jackpot",t.isJackpot),Gn(4),Qo(t.title),Gn(2),Qo(t.message),Gn(),Yo(t.funFact?8:-1),Gn(),Yo(t.rewardCoins?9:-1),Gn(),Yo(t.rewardGems?10:-1)}}var W3={particleCount:80,spread:70,origin:{y:.6}},$3={particleCount:220,spread:120,startVelocity:55,origin:{y:.55}},Sp=class n{gameState=ae(fs);ngZone=ae(jt);constructor(){ud(()=>{let e=this.gameState.activeCard();e&&this.celebrate(e)})}ngOnDestroy(){this.ngZone.runOutsideAngular(()=>w0.reset())}celebrate(e){if(!e.isJackpot&&!e.rewardCoins)return;let t=e.isJackpot?$3:W3;this.ngZone.runOutsideAngular(()=>{w0(t)})}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=yr({type:n,selectors:[["app-outcome-modal"]],decls:1,vars:1,consts:[[1,"backdrop"],["role","dialog","aria-modal","true","aria-labelledby","outcome-title",1,"scroll"],["aria-hidden","true",1,"bow"],["id","outcome-title",1,"title"],[1,"message"],[1,"fun-fact"],[1,"reward-badge"],[1,"reward-badge","gems"],["type","button",1,"continue",3,"click"]],template:function(t,i){if(t&1&&Xo(0,j3,13,7,"div",0),t&2){let r;Yo((r=i.gameState.activeCard())?0:-1,r)}},dependencies:[ay],styles:[".backdrop[_ngcontent-%COMP%]{position:fixed;inset:0;z-index:1000;display:grid;place-items:center;padding:16px;background:#050a1966;font-family:Trebuchet MS,system-ui,-apple-system,sans-serif}.scroll[_ngcontent-%COMP%]{position:relative;width:min(100%,340px);padding:34px 22px 20px;border-radius:14px;background:linear-gradient(90deg,#f3e2b4,#fcf2d4 20% 80%,#f3e2b4);border-top:10px solid #e2c98a;border-bottom:10px solid #e2c98a;color:#3a2a12;text-align:center;box-shadow:0 16px 40px #00000073;animation:_ngcontent-%COMP%_pop .25s ease-out}.scroll.jackpot[_ngcontent-%COMP%]{background:linear-gradient(90deg,#ffd95a,#fff3b0 20% 80%,#ffd95a);box-shadow:0 0 40px #ffc933cc,0 16px 40px #00000073}.bow[_ngcontent-%COMP%]{position:absolute;top:-28px;left:50%;transform:translate(-50%);font-size:2.6rem;filter:drop-shadow(0 2px 2px rgb(0 0 0 / .3))}.title[_ngcontent-%COMP%]{margin:0 0 8px;font-size:1.4rem}.message[_ngcontent-%COMP%]{margin:0 0 12px;font-size:1.1rem;line-height:1.35}.fun-fact[_ngcontent-%COMP%]{margin:0 0 14px;font-size:1.05rem;line-height:1.35}.reward-badge[_ngcontent-%COMP%]{display:inline-block;margin:0 4px 16px;padding:8px 20px;border-radius:999px;background:#d7263d;color:#fff;font-size:1.3rem;font-weight:800}.reward-badge.gems[_ngcontent-%COMP%]{background:#2a6fdb}.continue[_ngcontent-%COMP%]{display:block;width:100%;min-height:48px;border:0;border-radius:14px;background:#1f7a3d;color:#fff;font-family:inherit;font-size:1.15rem;font-weight:700;cursor:pointer}.continue[_ngcontent-%COMP%]:active{filter:brightness(.9)}@media(orientation:landscape){.backdrop[_ngcontent-%COMP%]{place-items:center end;padding-right:4%;background:transparent;pointer-events:none}.scroll[_ngcontent-%COMP%]{pointer-events:auto}}@keyframes _ngcontent-%COMP%_pop{0%{opacity:0;transform:scale(.85)}to{opacity:1;transform:scale(1)}}"]})};var Mp=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=yr({type:n,selectors:[["app-root"]],decls:2,vars:0,template:function(t,i){t&1&&Zo(0,"app-game-board")(1,"app-outcome-modal")},dependencies:[xp,Sp],encapsulation:2})};gy(Mp,rb).catch(n=>console.error(n));
