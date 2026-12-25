var $T=Object.defineProperty,qT=Object.defineProperties;var YT=Object.getOwnPropertyDescriptors;var V0=Object.getOwnPropertySymbols;var XT=Object.prototype.hasOwnProperty,ZT=Object.prototype.propertyIsEnumerable;var z0=(n,e,t)=>e in n?$T(n,e,{enumerable:!0,configurable:!0,writable:!0,value:t}):n[e]=t,he=(n,e)=>{for(var t in e||={})XT.call(e,t)&&z0(n,t,e[t]);if(V0)for(var t of V0(e))ZT.call(e,t)&&z0(n,t,e[t]);return n},rt=(n,e)=>qT(n,YT(e));var Ja=[null],eu=[!1],To=1,KT=null,Mn=Symbol("SIGNAL");function Re(n){let e=Ja[0];return Ja[0]=n,e}function ru(){return Ja[0]}var Io={version:0,lastCleanEpoch:0,dirty:!1,producers:void 0,producersTail:void 0,consumers:void 0,consumersTail:void 0,recomputing:!1,consumerAllowSignalWrites:!1,consumerIsAlwaysLive:!1,kind:"unknown",producerMustRecompute:()=>!1,producerRecomputeValue:()=>{},consumerMarkedDirty:()=>{},consumerOnSignalRead:()=>{}};function Ao(n){if(eu[0])throw new Error("");let e=Ja[0];if(e===null)return;e.consumerOnSignalRead(n);let t=e.producersTail;if(t!==void 0&&t.producer===n)return;let i,r=e.recomputing;if(r&&(i=t!==void 0?t.nextProducer:e.producers,i!==void 0&&i.producer===n)){e.producersTail=i,i.lastReadVersion=n.version,i.knownValidAtEpoch=To;return}let o=n.consumersTail;if(o!==void 0&&o.consumer===e&&(!r||o.knownValidAtEpoch===To))return;let s=ys(e),a={producer:n,consumer:e,nextProducer:i,prevConsumer:void 0,knownValidAtEpoch:To,lastReadVersion:n.version,nextConsumer:void 0};e.producersTail=a,t!==void 0?t.nextProducer=a:e.producers=a,s&&$0(n,a)}function G0(){To++}function Qa(n){if(!(ys(n)&&!n.dirty)&&!(!n.dirty&&n.lastCleanEpoch===To)){if(!n.producerMustRecompute(n)&&!ec(n)){iu(n);return}n.producerRecomputeValue(n),iu(n)}}function Cp(n){if(n.consumers===void 0)return;let e=eu[0];eu[0]=!0;try{for(let t=n.consumers;t!==void 0;t=t.nextConsumer){let i=t.consumer;i.dirty||JT(i)}}finally{eu[0]=e}}function Ip(){return Ja[0]?.consumerAllowSignalWrites!==!1}function JT(n){n.dirty=!0,Cp(n),n.consumerMarkedDirty?.(n)}function iu(n){n.dirty=!1,n.lastCleanEpoch=To}function Ro(n){return n&&j0(n),Re(n)}function j0(n){if(n.producersTail?.knownValidAtEpoch===To){let e=n.producers;for(;e!==void 0;)e.knownValidAtEpoch=null,e=e.nextProducer}n.producersTail=void 0,n.recomputing=!0}function gs(n,e){Re(e),n&&W0(n)}function W0(n){n.recomputing=!1;let e=n.producersTail,t=e!==void 0?e.nextProducer:n.producers;if(t!==void 0){if(ys(n))do t=Ap(t);while(t!==void 0);e!==void 0?e.nextProducer=void 0:n.producers=void 0}}function ec(n){for(let e=n.producers;e!==void 0;e=e.nextProducer){let t=e.producer,i=e.lastReadVersion;if(i!==t.version||(Qa(t),i!==t.version))return!0}return!1}function Do(n){if(ys(n)){let e=n.producers;for(;e!==void 0;)e=Ap(e)}n.producers=void 0,n.producersTail=void 0,n.consumers=void 0,n.consumersTail=void 0}function $0(n,e){let t=n.consumersTail,i=ys(n);if(t!==void 0?(e.nextConsumer=t.nextConsumer,t.nextConsumer=e):(e.nextConsumer=void 0,n.consumers=e),e.prevConsumer=t,n.consumersTail=e,!i)for(let r=n.producers;r!==void 0;r=r.nextProducer)$0(r.producer,r)}function Ap(n){let e=n.producer,t=n.nextProducer,i=n.nextConsumer,r=n.prevConsumer;if(n.nextConsumer=void 0,n.prevConsumer=void 0,i!==void 0?i.prevConsumer=r:e.consumersTail=r,r!==void 0)r.nextConsumer=i;else if(e.consumers=i,!ys(e)){let o=e.producers;for(;o!==void 0;)o=Ap(o)}return t}function ys(n){return n.consumerIsAlwaysLive||n.consumers!==void 0}function ou(n){KT?.(n)}function su(n,e){return Object.is(n,e)}function tc(n,e){let t=Object.create(QT);t.computation=n,e!==void 0&&(t.equal=e);let i=()=>{if(Qa(t),Ao(t),t.value===Co)throw t.error;return t.value};return i[Mn]=t,ou(t),i}var tu=Symbol("UNSET"),nu=Symbol("COMPUTING"),Co=Symbol("ERRORED"),QT=rt(he({},Io),{value:tu,dirty:!0,error:null,equal:su,kind:"computed",producerMustRecompute(n){return n.value===tu||n.value===nu},producerRecomputeValue(n){if(n.value===nu)throw new Error("");let e=n.value;n.value=nu;let t=Ro(n),i,r=!1;try{i=n.computation(),Re(null),r=e!==tu&&e!==Co&&i!==Co&&n.equal(e,i),n.error=null}catch(o){i=Co,n.error=o}finally{gs(n,t)}if(r){n.value=e;return}n.value=i,n.version++}});function eC(){throw new Error}var q0=eC;function Y0(n){q0(n)}function Rp(n){q0=n}var tC=null;function Dp(n,e){let t=Object.create(nc);t.value=n,e!==void 0&&(t.equal=e);let i=()=>X0(t);return i[Mn]=t,ou(t),[i,s=>No(t,s),s=>Np(t,s)]}function X0(n){return Ao(n),n.value}function No(n,e){Ip()||Y0(n),n.equal(n.value,e)||(n.value=e,nC(n))}function Np(n,e){Ip()||Y0(n),No(n,e(n.value))}var nc=rt(he({},Io),{equal:su,value:void 0,kind:"signal"});function nC(n){n.version++,G0(),Cp(n),tC?.(n)}var Pp=rt(he({},Io),{consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,dirty:!0,kind:"effect"});function Op(n){if(n.dirty=!1,n.version>0&&!ec(n))return;n.version++;let e=Ro(n);try{n.cleanup(),n.fn()}finally{gs(n,e)}}var Lp=[void 0];function au(){return Lp[0]}function ji(n){let e=Lp[0];return Lp[0]=n,e}var Z0=Symbol("NotFound");function vs(n){return n===Z0||n?.name==="\u0275NotFound"}function K0(n){let e=Re(null);try{return n()}finally{Re(e)}}function qe(n){return typeof n=="function"}function _s(n){let t=n(i=>{Error.call(i),i.stack=new Error().stack});return t.prototype=Object.create(Error.prototype),t.prototype.constructor=t,t}var cu=_s(n=>function(t){n(this),this.message=t?`${t.length} errors occurred during unsubscription:
${t.map((i,r)=>`${r+1}) ${i.toString()}`).join(`
  `)}`:"",this.name="UnsubscriptionError",this.errors=t});function ic(n,e){if(n){let t=n.indexOf(e);0<=t&&n.splice(t,1)}}var dn=class n{constructor(e){this.initialTeardown=e,this.closed=!1,this._parentage=null,this._finalizers=null}unsubscribe(){let e;if(!this.closed){this.closed=!0;let{_parentage:t}=this;if(t)if(this._parentage=null,Array.isArray(t))for(let o of t)o.remove(this);else t.remove(this);let{initialTeardown:i}=this;if(qe(i))try{i()}catch(o){e=o instanceof cu?o.errors:[o]}let{_finalizers:r}=this;if(r){this._finalizers=null;for(let o of r)try{J0(o)}catch(s){e=e??[],s instanceof cu?e=[...e,...s.errors]:e.push(s)}}if(e)throw new cu(e)}}add(e){var t;if(e&&e!==this)if(this.closed)J0(e);else{if(e instanceof n){if(e.closed||e._hasParent(this))return;e._addParent(this)}(this._finalizers=(t=this._finalizers)!==null&&t!==void 0?t:[]).push(e)}}_hasParent(e){let{_parentage:t}=this;return t===e||Array.isArray(t)&&t.includes(e)}_addParent(e){let{_parentage:t}=this;this._parentage=Array.isArray(t)?(t.push(e),t):t?[t,e]:e}_removeParent(e){let{_parentage:t}=this;t===e?this._parentage=null:Array.isArray(t)&&ic(t,e)}remove(e){let{_finalizers:t}=this;t&&ic(t,e),e instanceof n&&e._removeParent(this)}};dn.EMPTY=(()=>{let n=new dn;return n.closed=!0,n})();var Fp=dn.EMPTY;function lu(n){return n instanceof dn||n&&"closed"in n&&qe(n.remove)&&qe(n.add)&&qe(n.unsubscribe)}function J0(n){qe(n)?n():n.unsubscribe()}var Mi={onUnhandledError:null,onStoppedNotification:null,Promise:void 0,useDeprecatedSynchronousErrorHandling:!1,useDeprecatedNextContext:!1};var xs={setTimeout(n,e,...t){let{delegate:i}=xs;return i?.setTimeout?i.setTimeout(n,e,...t):setTimeout(n,e,...t)},clearTimeout(n){let{delegate:e}=xs;return(e?.clearTimeout||clearTimeout)(n)},delegate:void 0};function uu(n){xs.setTimeout(()=>{let{onUnhandledError:e}=Mi;if(e)e(n);else throw n})}function rc(){}var Q0=kp("C",void 0,void 0);function e_(n){return kp("E",void 0,n)}function t_(n){return kp("N",n,void 0)}function kp(n,e,t){return{kind:n,value:e,error:t}}var Po=null;function Ss(n){if(Mi.useDeprecatedSynchronousErrorHandling){let e=!Po;if(e&&(Po={errorThrown:!1,error:null}),n(),e){let{errorThrown:t,error:i}=Po;if(Po=null,t)throw i}}else n()}function n_(n){Mi.useDeprecatedSynchronousErrorHandling&&Po&&(Po.errorThrown=!0,Po.error=n)}var Oo=class extends dn{constructor(e){super(),this.isStopped=!1,e?(this.destination=e,lu(e)&&e.add(this)):this.destination=oC}static create(e,t,i){return new Es(e,t,i)}next(e){this.isStopped?Bp(t_(e),this):this._next(e)}error(e){this.isStopped?Bp(e_(e),this):(this.isStopped=!0,this._error(e))}complete(){this.isStopped?Bp(Q0,this):(this.isStopped=!0,this._complete())}unsubscribe(){this.closed||(this.isStopped=!0,super.unsubscribe(),this.destination=null)}_next(e){this.destination.next(e)}_error(e){try{this.destination.error(e)}finally{this.unsubscribe()}}_complete(){try{this.destination.complete()}finally{this.unsubscribe()}}},iC=Function.prototype.bind;function Up(n,e){return iC.call(n,e)}var Hp=class{constructor(e){this.partialObserver=e}next(e){let{partialObserver:t}=this;if(t.next)try{t.next(e)}catch(i){du(i)}}error(e){let{partialObserver:t}=this;if(t.error)try{t.error(e)}catch(i){du(i)}else du(e)}complete(){let{partialObserver:e}=this;if(e.complete)try{e.complete()}catch(t){du(t)}}},Es=class extends Oo{constructor(e,t,i){super();let r;if(qe(e)||!e)r={next:e??void 0,error:t??void 0,complete:i??void 0};else{let o;this&&Mi.useDeprecatedNextContext?(o=Object.create(e),o.unsubscribe=()=>this.unsubscribe(),r={next:e.next&&Up(e.next,o),error:e.error&&Up(e.error,o),complete:e.complete&&Up(e.complete,o)}):r=e}this.destination=new Hp(r)}};function du(n){Mi.useDeprecatedSynchronousErrorHandling?n_(n):uu(n)}function rC(n){throw n}function Bp(n,e){let{onStoppedNotification:t}=Mi;t&&xs.setTimeout(()=>t(n,e))}var oC={closed:!0,next:rc,error:rC,complete:rc};var Ms=typeof Symbol=="function"&&Symbol.observable||"@@observable";function bi(n){return n}function fu(...n){return Vp(n)}function Vp(n){return n.length===0?bi:n.length===1?n[0]:function(t){return n.reduce((i,r)=>r(i),t)}}var ot=class n{constructor(e){e&&(this._subscribe=e)}lift(e){let t=new n;return t.source=this,t.operator=e,t}subscribe(e,t,i){let r=aC(e)?e:new Es(e,t,i);return Ss(()=>{let{operator:o,source:s}=this;r.add(o?o.call(r,s):s?this._subscribe(r):this._trySubscribe(r))}),r}_trySubscribe(e){try{return this._subscribe(e)}catch(t){e.error(t)}}forEach(e,t){return t=i_(t),new t((i,r)=>{let o=new Es({next:s=>{try{e(s)}catch(a){r(a),o.unsubscribe()}},error:r,complete:i});this.subscribe(o)})}_subscribe(e){var t;return(t=this.source)===null||t===void 0?void 0:t.subscribe(e)}[Ms](){return this}pipe(...e){return Vp(e)(this)}toPromise(e){return e=i_(e),new e((t,i)=>{let r;this.subscribe(o=>r=o,o=>i(o),()=>t(r))})}};ot.create=n=>new ot(n);function i_(n){var e;return(e=n??Mi.Promise)!==null&&e!==void 0?e:Promise}function sC(n){return n&&qe(n.next)&&qe(n.error)&&qe(n.complete)}function aC(n){return n&&n instanceof Oo||sC(n)&&lu(n)}function cC(n){return qe(n?.lift)}function gt(n){return e=>{if(cC(e))return e.lift(function(t){try{return n(t,this)}catch(i){this.error(i)}});throw new TypeError("Unable to lift unknown Observable type")}}function Mt(n,e,t,i,r){return new zp(n,e,t,i,r)}var zp=class extends Oo{constructor(e,t,i,r,o,s){super(e),this.onFinalize=o,this.shouldUnsubscribe=s,this._next=t?function(a){try{t(a)}catch(c){e.error(c)}}:super._next,this._error=r?function(a){try{r(a)}catch(c){e.error(c)}finally{this.unsubscribe()}}:super._error,this._complete=i?function(){try{i()}catch(a){e.error(a)}finally{this.unsubscribe()}}:super._complete}unsubscribe(){var e;if(!this.shouldUnsubscribe||this.shouldUnsubscribe()){let{closed:t}=this;super.unsubscribe(),!t&&((e=this.onFinalize)===null||e===void 0||e.call(this))}}};var r_=_s(n=>function(){n(this),this.name="ObjectUnsubscribedError",this.message="object unsubscribed"});var jt=class extends ot{constructor(){super(),this.closed=!1,this.currentObservers=null,this.observers=[],this.isStopped=!1,this.hasError=!1,this.thrownError=null}lift(e){let t=new hu(this,this);return t.operator=e,t}_throwIfClosed(){if(this.closed)throw new r_}next(e){Ss(()=>{if(this._throwIfClosed(),!this.isStopped){this.currentObservers||(this.currentObservers=Array.from(this.observers));for(let t of this.currentObservers)t.next(e)}})}error(e){Ss(()=>{if(this._throwIfClosed(),!this.isStopped){this.hasError=this.isStopped=!0,this.thrownError=e;let{observers:t}=this;for(;t.length;)t.shift().error(e)}})}complete(){Ss(()=>{if(this._throwIfClosed(),!this.isStopped){this.isStopped=!0;let{observers:e}=this;for(;e.length;)e.shift().complete()}})}unsubscribe(){this.isStopped=this.closed=!0,this.observers=this.currentObservers=null}get observed(){var e;return((e=this.observers)===null||e===void 0?void 0:e.length)>0}_trySubscribe(e){return this._throwIfClosed(),super._trySubscribe(e)}_subscribe(e){return this._throwIfClosed(),this._checkFinalizedStatuses(e),this._innerSubscribe(e)}_innerSubscribe(e){let{hasError:t,isStopped:i,observers:r}=this;return t||i?Fp:(this.currentObservers=null,r.push(e),new dn(()=>{this.currentObservers=null,ic(r,e)}))}_checkFinalizedStatuses(e){let{hasError:t,thrownError:i,isStopped:r}=this;t?e.error(i):r&&e.complete()}asObservable(){let e=new ot;return e.source=this,e}};jt.create=(n,e)=>new hu(n,e);var hu=class extends jt{constructor(e,t){super(),this.destination=e,this.source=t}next(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.next)===null||i===void 0||i.call(t,e)}error(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.error)===null||i===void 0||i.call(t,e)}complete(){var e,t;(t=(e=this.destination)===null||e===void 0?void 0:e.complete)===null||t===void 0||t.call(e)}_subscribe(e){var t,i;return(i=(t=this.source)===null||t===void 0?void 0:t.subscribe(e))!==null&&i!==void 0?i:Fp}};var fn=class extends jt{constructor(e){super(),this._value=e}get value(){return this.getValue()}_subscribe(e){let t=super._subscribe(e);return!t.closed&&e.next(this._value),t}getValue(){let{hasError:e,thrownError:t,_value:i}=this;if(e)throw t;return this._throwIfClosed(),i}next(e){super.next(this._value=e)}};var hn=new ot(n=>n.complete());function o_(n){return n&&qe(n.schedule)}function s_(n){return n[n.length-1]}function a_(n){return qe(s_(n))?n.pop():void 0}function Br(n){return o_(s_(n))?n.pop():void 0}function l_(n,e,t,i){function r(o){return o instanceof t?o:new t(function(s){s(o)})}return new(t||(t=Promise))(function(o,s){function a(u){try{l(i.next(u))}catch(d){s(d)}}function c(u){try{l(i.throw(u))}catch(d){s(d)}}function l(u){u.done?o(u.value):r(u.value).then(a,c)}l((i=i.apply(n,e||[])).next())})}function c_(n){var e=typeof Symbol=="function"&&Symbol.iterator,t=e&&n[e],i=0;if(t)return t.call(n);if(n&&typeof n.length=="number")return{next:function(){return n&&i>=n.length&&(n=void 0),{value:n&&n[i++],done:!n}}};throw new TypeError(e?"Object is not iterable.":"Symbol.iterator is not defined.")}function Lo(n){return this instanceof Lo?(this.v=n,this):new Lo(n)}function u_(n,e,t){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var i=t.apply(n,e||[]),r,o=[];return r=Object.create((typeof AsyncIterator=="function"?AsyncIterator:Object).prototype),a("next"),a("throw"),a("return",s),r[Symbol.asyncIterator]=function(){return this},r;function s(h){return function(g){return Promise.resolve(g).then(h,d)}}function a(h,g){i[h]&&(r[h]=function(_){return new Promise(function(p,m){o.push([h,_,p,m])>1||c(h,_)})},g&&(r[h]=g(r[h])))}function c(h,g){try{l(i[h](g))}catch(_){f(o[0][3],_)}}function l(h){h.value instanceof Lo?Promise.resolve(h.value.v).then(u,d):f(o[0][2],h)}function u(h){c("next",h)}function d(h){c("throw",h)}function f(h,g){h(g),o.shift(),o.length&&c(o[0][0],o[0][1])}}function d_(n){if(!Symbol.asyncIterator)throw new TypeError("Symbol.asyncIterator is not defined.");var e=n[Symbol.asyncIterator],t;return e?e.call(n):(n=typeof c_=="function"?c_(n):n[Symbol.iterator](),t={},i("next"),i("throw"),i("return"),t[Symbol.asyncIterator]=function(){return this},t);function i(o){t[o]=n[o]&&function(s){return new Promise(function(a,c){s=n[o](s),r(a,c,s.done,s.value)})}}function r(o,s,a,c){Promise.resolve(c).then(function(l){o({value:l,done:a})},s)}}var pu=(n=>n&&typeof n.length=="number"&&typeof n!="function");function mu(n){return qe(n?.then)}function gu(n){return qe(n[Ms])}function yu(n){return Symbol.asyncIterator&&qe(n?.[Symbol.asyncIterator])}function vu(n){return new TypeError(`You provided ${n!==null&&typeof n=="object"?"an invalid object":`'${n}'`} where a stream was expected. You can provide an Observable, Promise, ReadableStream, Array, AsyncIterable, or Iterable.`)}function lC(){return typeof Symbol!="function"||!Symbol.iterator?"@@iterator":Symbol.iterator}var _u=lC();function xu(n){return qe(n?.[_u])}function Su(n){return u_(this,arguments,function*(){let t=n.getReader();try{for(;;){let{value:i,done:r}=yield Lo(t.read());if(r)return yield Lo(void 0);yield yield Lo(i)}}finally{t.releaseLock()}})}function Eu(n){return qe(n?.getReader)}function rn(n){if(n instanceof ot)return n;if(n!=null){if(gu(n))return uC(n);if(pu(n))return dC(n);if(mu(n))return fC(n);if(yu(n))return f_(n);if(xu(n))return hC(n);if(Eu(n))return pC(n)}throw vu(n)}function uC(n){return new ot(e=>{let t=n[Ms]();if(qe(t.subscribe))return t.subscribe(e);throw new TypeError("Provided object does not correctly implement Symbol.observable")})}function dC(n){return new ot(e=>{for(let t=0;t<n.length&&!e.closed;t++)e.next(n[t]);e.complete()})}function fC(n){return new ot(e=>{n.then(t=>{e.closed||(e.next(t),e.complete())},t=>e.error(t)).then(null,uu)})}function hC(n){return new ot(e=>{for(let t of n)if(e.next(t),e.closed)return;e.complete()})}function f_(n){return new ot(e=>{mC(n,e).catch(t=>e.error(t))})}function pC(n){return f_(Su(n))}function mC(n,e){var t,i,r,o;return l_(this,void 0,void 0,function*(){try{for(t=d_(n);i=yield t.next(),!i.done;){let s=i.value;if(e.next(s),e.closed)return}}catch(s){r={error:s}}finally{try{i&&!i.done&&(o=t.return)&&(yield o.call(t))}finally{if(r)throw r.error}}e.complete()})}function zn(n,e,t,i=0,r=!1){let o=e.schedule(function(){t(),r?n.add(this.schedule(null,i)):this.unsubscribe()},i);if(n.add(o),!r)return o}function Mu(n,e=0){return gt((t,i)=>{t.subscribe(Mt(i,r=>zn(i,n,()=>i.next(r),e),()=>zn(i,n,()=>i.complete(),e),r=>zn(i,n,()=>i.error(r),e)))})}function bu(n,e=0){return gt((t,i)=>{i.add(n.schedule(()=>t.subscribe(i),e))})}function h_(n,e){return rn(n).pipe(bu(e),Mu(e))}function p_(n,e){return rn(n).pipe(bu(e),Mu(e))}function m_(n,e){return new ot(t=>{let i=0;return e.schedule(function(){i===n.length?t.complete():(t.next(n[i++]),t.closed||this.schedule())})})}function g_(n,e){return new ot(t=>{let i;return zn(t,e,()=>{i=n[_u](),zn(t,e,()=>{let r,o;try{({value:r,done:o}=i.next())}catch(s){t.error(s);return}o?t.complete():t.next(r)},0,!0)}),()=>qe(i?.return)&&i.return()})}function wu(n,e){if(!n)throw new Error("Iterable cannot be null");return new ot(t=>{zn(t,e,()=>{let i=n[Symbol.asyncIterator]();zn(t,e,()=>{i.next().then(r=>{r.done?t.complete():t.next(r.value)})},0,!0)})})}function y_(n,e){return wu(Su(n),e)}function v_(n,e){if(n!=null){if(gu(n))return h_(n,e);if(pu(n))return m_(n,e);if(mu(n))return p_(n,e);if(yu(n))return wu(n,e);if(xu(n))return g_(n,e);if(Eu(n))return y_(n,e)}throw vu(n)}function Wt(n,e){return e?v_(n,e):rn(n)}function Qe(...n){let e=Br(n);return Wt(n,e)}function Gp(n,e){let t=qe(n)?n:()=>n,i=r=>r.error(t());return new ot(e?r=>e.schedule(i,0,r):i)}function Tu(n){return!!n&&(n instanceof ot||qe(n.lift)&&qe(n.subscribe))}var Fo=_s(n=>function(){n(this),this.name="EmptyError",this.message="no elements in sequence"});function kt(n,e){return gt((t,i)=>{let r=0;t.subscribe(Mt(i,o=>{i.next(n.call(e,o,r++))}))})}var{isArray:gC}=Array;function yC(n,e){return gC(e)?n(...e):n(e)}function __(n){return kt(e=>yC(n,e))}var{isArray:vC}=Array,{getPrototypeOf:_C,prototype:xC,keys:SC}=Object;function x_(n){if(n.length===1){let e=n[0];if(vC(e))return{args:e,keys:null};if(EC(e)){let t=SC(e);return{args:t.map(i=>e[i]),keys:t}}}return{args:n,keys:null}}function EC(n){return n&&typeof n=="object"&&_C(n)===xC}function S_(n,e){return n.reduce((t,i,r)=>(t[i]=e[r],t),{})}function Cu(...n){let e=Br(n),t=a_(n),{args:i,keys:r}=x_(n);if(i.length===0)return Wt([],e);let o=new ot(MC(i,e,r?s=>S_(r,s):bi));return t?o.pipe(__(t)):o}function MC(n,e,t=bi){return i=>{E_(e,()=>{let{length:r}=n,o=new Array(r),s=r,a=r;for(let c=0;c<r;c++)E_(e,()=>{let l=Wt(n[c],e),u=!1;l.subscribe(Mt(i,d=>{o[c]=d,u||(u=!0,a--),a||i.next(t(o.slice()))},()=>{--s||i.complete()}))},i)},i)}}function E_(n,e,t){n?zn(t,n,e):e()}function M_(n,e,t,i,r,o,s,a){let c=[],l=0,u=0,d=!1,f=()=>{d&&!c.length&&!l&&e.complete()},h=_=>l<i?g(_):c.push(_),g=_=>{o&&e.next(_),l++;let p=!1;rn(t(_,u++)).subscribe(Mt(e,m=>{r?.(m),o?h(m):e.next(m)},()=>{p=!0},void 0,()=>{if(p)try{for(l--;c.length&&l<i;){let m=c.shift();s?zn(e,s,()=>g(m)):g(m)}f()}catch(m){e.error(m)}}))};return n.subscribe(Mt(e,h,()=>{d=!0,f()})),()=>{a?.()}}function Dn(n,e,t=1/0){return qe(e)?Dn((i,r)=>kt((o,s)=>e(i,o,r,s))(rn(n(i,r))),t):(typeof e=="number"&&(t=e),gt((i,r)=>M_(i,r,n,t)))}function b_(n=1/0){return Dn(bi,n)}function w_(){return b_(1)}function bs(...n){return w_()(Wt(n,Br(n)))}function oc(n){return new ot(e=>{rn(n()).subscribe(e)})}function ur(n,e){return gt((t,i)=>{let r=0;t.subscribe(Mt(i,o=>n.call(e,o,r++)&&i.next(o)))})}function ws(n){return gt((e,t)=>{let i=null,r=!1,o;i=e.subscribe(Mt(t,void 0,void 0,s=>{o=rn(n(s,ws(n)(e))),i?(i.unsubscribe(),i=null,o.subscribe(t)):r=!0})),r&&(i.unsubscribe(),i=null,o.subscribe(t))})}function Iu(n,e){return qe(e)?Dn(n,e,1):Dn(n,1)}function T_(n){return gt((e,t)=>{let i=!1;e.subscribe(Mt(t,r=>{i=!0,t.next(r)},()=>{i||t.next(n),t.complete()}))})}function Hr(n){return n<=0?()=>hn:gt((e,t)=>{let i=0;e.subscribe(Mt(t,r=>{++i<=n&&(t.next(r),n<=i&&t.complete())}))})}function C_(n=bC){return gt((e,t)=>{let i=!1;e.subscribe(Mt(t,r=>{i=!0,t.next(r)},()=>i?t.complete():t.error(n())))})}function bC(){return new Fo}function jp(n){return gt((e,t)=>{try{e.subscribe(t)}finally{t.add(n)}})}function dr(n,e){let t=arguments.length>=2;return i=>i.pipe(n?ur((r,o)=>n(r,o,i)):bi,Hr(1),t?T_(e):C_(()=>new Fo))}function Au(n){return n<=0?()=>hn:gt((e,t)=>{let i=[];e.subscribe(Mt(t,r=>{i.push(r),n<i.length&&i.shift()},()=>{for(let r of i)t.next(r);t.complete()},void 0,()=>{i=null}))})}function Wp(...n){let e=Br(n);return gt((t,i)=>{(e?bs(n,t,e):bs(n,t)).subscribe(i)})}function Gn(n,e){return gt((t,i)=>{let r=null,o=0,s=!1,a=()=>s&&!r&&i.complete();t.subscribe(Mt(i,c=>{r?.unsubscribe();let l=0,u=o++;rn(n(c,u)).subscribe(r=Mt(i,d=>i.next(e?e(c,d,u,l++):d),()=>{r=null,a()}))},()=>{s=!0,a()}))})}function sc(n){return gt((e,t)=>{rn(n).subscribe(Mt(t,()=>t.complete(),rc)),!t.closed&&e.subscribe(t)})}function ai(n,e,t){let i=qe(n)||e||t?{next:n,error:e,complete:t}:n;return i?gt((r,o)=>{var s;(s=i.subscribe)===null||s===void 0||s.call(i);let a=!0;r.subscribe(Mt(o,c=>{var l;(l=i.next)===null||l===void 0||l.call(i,c),o.next(c)},()=>{var c;a=!1,(c=i.complete)===null||c===void 0||c.call(i),o.complete()},c=>{var l;a=!1,(l=i.error)===null||l===void 0||l.call(i,c),o.error(c)},()=>{var c,l;a&&((c=i.unsubscribe)===null||c===void 0||c.call(i)),(l=i.finalize)===null||l===void 0||l.call(i)}))}):bi}var sm="https://angular.dev/best-practices/security#preventing-cross-site-scripting-xss",Ne=class extends Error{code;constructor(e,t){super(uc(e,t)),this.code=e}};function wC(n){return`NG0${Math.abs(n)}`}function uc(n,e){return`${wC(n)}${e?": "+e:""}`}function yt(n){for(let e in n)if(n[e]===yt)return e;throw Error("")}function dc(n){if(typeof n=="string")return n;if(Array.isArray(n))return`[${n.map(dc).join(", ")}]`;if(n==null)return""+n;let e=n.overriddenName||n.name;if(e)return`${e}`;let t=n.toString();if(t==null)return""+t;let i=t.indexOf(`
`);return i>=0?t.slice(0,i):t}function am(n,e){return n?e?`${n} ${e}`:n:e||""}var TC=yt({__forward_ref__:yt});function ku(n){return n.__forward_ref__=ku,n}function Kn(n){return N_(n)?n():n}function N_(n){return typeof n=="function"&&Object.hasOwn(n,TC)&&n.__forward_ref__===ku}function ct(n){return{token:n.token,providedIn:n.providedIn||null,factory:n.factory,value:void 0}}function fc(n){return CC(n,Uu)}function cm(n){return fc(n)!==null}function CC(n,e){return Object.hasOwn(n,e)&&n[e]||null}function IC(n){let e=n?.[Uu]??null;return e||null}function qp(n){return n&&Object.hasOwn(n,Du)?n[Du]:null}var Uu=yt({\u0275prov:yt}),Du=yt({\u0275inj:yt}),Fe=class{_desc;ngMetadataName="InjectionToken";\u0275prov;constructor(e,t){this._desc=e,this.\u0275prov=void 0,typeof t=="number"?this.__NG_ELEMENT_ID__=t:t!==void 0&&(this.\u0275prov=ct({token:this,providedIn:t.providedIn||"root",factory:t.factory}))}get multi(){return this}toString(){return`InjectionToken ${this._desc}`}};function lm(n){return n&&!!n.\u0275providers}var um=yt({\u0275cmp:yt}),dm=yt({\u0275dir:yt}),fm=yt({\u0275pipe:yt}),hm=yt({\u0275mod:yt}),Yp=yt({\u0275fac:yt}),Vo=yt({__NG_ELEMENT_ID__:yt}),I_=yt({__NG_ENV_ID__:yt});function P_(n){return Hu(n,"@NgModule"),n[hm]||null}function zo(n){return Hu(n,"@Component"),n[um]||null}function Bu(n){return Hu(n,"@Directive"),n[dm]||null}function O_(n){return Hu(n,"@Pipe"),n[fm]||null}function Hu(n,e){if(n==null)throw new Ne(-919,!1)}function pm(n){return typeof n=="string"?n:n==null?"":String(n)}var L_=yt({ngErrorCode:yt}),AC=yt({ngErrorMessage:yt}),RC=yt({ngTokenPath:yt});function mm(n,e){return F_("",-200,e)}function Vu(n,e){throw new Ne(-201,!1)}function F_(n,e,t){let i=new Ne(e,n);return i[L_]=e,i[AC]=n,t&&(i[RC]=t),i}function DC(n){return n[L_]}var Xp;function k_(){return Xp}function Zn(n){let e=Xp;return Xp=n,e}function gm(n,e,t){let i=fc(n);if(i&&i.providedIn=="root")return i.value===void 0?i.value=i.factory():i.value;if(t&8)return null;if(e!==void 0)return e;Vu(n,"")}var NC={},ko=NC,PC="__NG_DI_FLAG__",Zp=class{injector;constructor(e){this.injector=e}retrieve(e,t){let i=Uo(t)||0;try{return this.injector.get(e,i&8?null:ko,i)}catch(r){if(vs(r))return r;throw r}}};function OC(n,e=0){let t=au();if(t===void 0)throw new Ne(-203,!1);if(t===null)return gm(n,void 0,e);{let i=LC(e),r=t.retrieve(n,i);if(vs(r)){if(i.optional)return null;throw r}return r}}function Ke(n,e=0){return(k_()||OC)(Kn(n),e)}function oe(n,e){return Ke(n,Uo(e))}function Uo(n){return typeof n>"u"||typeof n=="number"?n:0|(n.optional&&8)|(n.host&&1)|(n.self&&2)|(n.skipSelf&&4)}function LC(n){return{optional:!!(n&8),host:!!(n&1),self:!!(n&2),skipSelf:!!(n&4)}}function Kp(n){let e=[];for(let t=0;t<n.length;t++){let i=Kn(n[t]);if(Array.isArray(i)){if(i.length===0)throw new Ne(900,!1);let r,o=0;for(let s=0;s<i.length;s++){let a=i[s],c=FC(a);typeof c=="number"?c===-1?r=a.token:o|=c:r=a}e.push(Ke(r,o))}else e.push(Ke(i))}return e}function FC(n){return n[PC]}function Cs(n,e){let t=Object.hasOwn(n,Yp);return t?n[Yp]:null}function U_(n,e,t){if(n.length!==e.length)return!1;for(let i=0;i<n.length;i++){let r=n[i],o=e[i];if(t&&(r=t(r),o=t(o)),o!==r)return!1}return!0}function B_(n){return n.flat(Number.POSITIVE_INFINITY)}function zu(n,e){n.forEach(t=>Array.isArray(t)?zu(t,e):e(t))}function ym(n,e,t){e>=n.length?n.push(t):n.splice(e,0,t)}function hc(n,e){return e>=n.length-1?n.pop():n.splice(e,1)[0]}function H_(n,e,t,i){let r=n.length;if(r==e)n.push(t,i);else if(r===1)n.push(i,n[0]),n[0]=t;else{for(r--,n.push(n[r-1],n[r]);r>e;){let o=r-2;n[r]=n[o],r--}n[e]=t,n[e+1]=i}}function V_(n,e,t){let i=As(n,e);return i>=0?n[i|1]=t:(i=~i,H_(n,i,e,t)),i}function Gu(n,e){let t=As(n,e);if(t>=0)return n[t|1]}function As(n,e){return kC(n,e,1)}function kC(n,e,t){let i=0,r=n.length>>t;for(;r!==i;){let o=i+(r-i>>1),s=n[o<<t];if(e===s)return o<<t;s>e?r=o:i=o+1}return~(r<<t)}var Go={},hr=[],Rs=new Fe(""),vm=new Fe("",-1),_m=new Fe(""),Is=class{get(e,t=ko){if(t===ko){let r=F_("",-201);throw r.name="\u0275NotFound",r}return t}};function Vr(n){return{\u0275providers:n}}function z_(n){return Vr([{provide:Rs,multi:!0,useValue:n}])}function G_(...n){return{\u0275providers:xm(!0,n),\u0275fromNgModule:!0}}function xm(n,...e){let t=[],i=new Set,r,o=s=>{t.push(s)};return zu(e,s=>{let a=s;Nu(a,o,[],i)&&(r||=[],r.push(a))}),r!==void 0&&j_(r,o),t}function j_(n,e){for(let t=0;t<n.length;t++){let{ngModule:i,providers:r}=n[t];Sm(r,o=>{e(o,i)})}}function Nu(n,e,t,i){if(n=Kn(n),!n)return!1;let r=null,o=qp(n),s=!o&&zo(n);if(!o&&!s){let c=n.ngModule;if(o=qp(c),o)r=c;else return!1}else{if(s&&!s.standalone)return!1;r=n}let a=i.has(r);if(s){if(a)return!1;if(i.add(r),s.dependencies){let c=typeof s.dependencies=="function"?s.dependencies():s.dependencies;for(let l of c)Nu(l,e,t,i)}}else if(o){if(o.imports!=null&&!a){i.add(r);let l;zu(o.imports,u=>{Nu(u,e,t,i)&&(l||=[],l.push(u))}),l!==void 0&&j_(l,e)}if(!a){let l=Cs(r)||(()=>new r);e({provide:r,useFactory:l,deps:hr},r),e({provide:_m,useValue:r,multi:!0},r),e({provide:Rs,useValue:()=>Ke(r),multi:!0},r)}let c=o.providers;if(c!=null&&!a){let l=n;Sm(c,u=>{e(u,l)})}}else return!1;return r!==n&&n.providers!==void 0}function Sm(n,e){for(let t of n)lm(t)&&(t=t.\u0275providers),Array.isArray(t)?Sm(t,e):e(t)}var UC=yt({provide:String,useValue:yt});function W_(n){return n!==null&&typeof n=="object"&&UC in n}function BC(n){return!!(n&&n.useExisting)}function HC(n){return!!(n&&n.useFactory)}function Pu(n){return typeof n=="function"}var pc=new Fe(""),Ru={},A_={},$p;function mc(){return $p===void 0&&($p=new Is),$p}var pn=class{},Bo=class extends pn{parent;source;scopes;records=new Map;_ngOnDestroyHooks=new Set;_onDestroyHooks=[];get destroyed(){return this._destroyed}_destroyed=!1;injectorDefTypes;constructor(e,t,i,r){super(),this.parent=t,this.source=i,this.scopes=r,Qp(e,s=>this.processProvider(s)),this.records.set(vm,Ts(void 0,this)),r.has("environment")&&this.records.set(pn,Ts(void 0,this));let o=this.records.get(pc);o!=null&&typeof o.value=="string"&&this.scopes.add(o.value),this.injectorDefTypes=new Set(this.get(_m,hr,{self:!0}))}retrieve(e,t){let i=Uo(t)||0;try{return this.get(e,ko,i)}catch(r){if(vs(r))return r;throw r}}destroy(){ac(this),this._destroyed=!0;let e=Re(null);try{for(let i of this._ngOnDestroyHooks)i.ngOnDestroy();let t=this._onDestroyHooks;this._onDestroyHooks=[];for(let i of t)i()}finally{this.records.clear(),this._ngOnDestroyHooks.clear(),this.injectorDefTypes.clear(),Re(e)}}onDestroy(e){return ac(this),this._onDestroyHooks.push(e),()=>this.removeOnDestroy(e)}runInContext(e){ac(this);let t=ji(this),i=Zn(void 0),r;try{return e()}finally{ji(t),Zn(i)}}get(e,t=ko,i){if(ac(this),Object.hasOwn(e,I_))return e[I_](this);let r=Uo(i),o,s=ji(this),a=Zn(void 0);try{if(!(r&4)){let l=this.records.get(e);if(l===void 0){let u=WC(e)&&fc(e);u&&this.injectableDefInScope(u)?l=Ts(Jp(e),Ru):l=null,this.records.set(e,l)}if(l!=null)return this.hydrate(e,l,r)}let c=r&2?mc():this.parent;return t=r&8&&t===ko?null:t,c.get(e,t)}catch(c){let l=DC(c);throw l===-200||l===-201?new Ne(l,null):c}finally{Zn(a),ji(s)}}resolveInjectorInitializers(){let e=Re(null),t=ji(this),i=Zn(void 0),r;try{let o=this.get(Rs,hr,{self:!0});for(let s of o)s()}finally{ji(t),Zn(i),Re(e)}}toString(){return"R3Injector[...]"}processProvider(e){e=Kn(e);let t=Pu(e)?e:Kn(e&&e.provide),i=zC(e);if(!Pu(e)&&e.multi===!0){let r=this.records.get(t);r||(r=Ts(void 0,Ru,!0),r.factory=()=>Kp(r.multi),this.records.set(t,r)),t=e,r.multi.push(e)}this.records.set(t,i)}hydrate(e,t,i){let r=Re(null);try{if(t.value===A_)throw mm("");return t.value===Ru&&(t.value=A_,t.value=t.factory(void 0,i)),typeof t.value=="object"&&t.value&&jC(t.value)&&this._ngOnDestroyHooks.add(t.value),t.value}finally{Re(r)}}injectableDefInScope(e){if(!e.providedIn)return!1;let t=Kn(e.providedIn);return typeof t=="string"?t==="any"||this.scopes.has(t):this.injectorDefTypes.has(t)}removeOnDestroy(e){let t=this._onDestroyHooks.indexOf(e);t!==-1&&this._onDestroyHooks.splice(t,1)}};function Jp(n){let e=fc(n),t=e!==null?e.factory:Cs(n);if(t!==null)return t;if(n instanceof Fe)throw new Ne(-204,!1);if(n instanceof Function)return VC(n);throw new Ne(-204,!1)}function VC(n){if(n.length>0)throw new Ne(-204,!1);let t=IC(n);return t!==null?()=>t.factory(n):()=>new n}function zC(n){if(W_(n))return Ts(void 0,n.useValue);{let e=$_(n);return Ts(e,Ru)}}function $_(n,e,t){let i;if(Pu(n)){let r=Kn(n);return Cs(r)||Jp(r)}else if(W_(n))i=()=>Kn(n.useValue);else if(HC(n))i=()=>n.useFactory(...Kp(n.deps||[]));else if(BC(n))i=(r,o)=>Ke(Kn(n.useExisting),o!==void 0&&o&8?8:void 0);else{let r=Kn(n&&(n.useClass||n.provide));if(GC(n))i=()=>new r(...Kp(n.deps));else return Cs(r)||Jp(r)}return i}function ac(n){if(n.destroyed)throw new Ne(-205,!1)}function Ts(n,e,t=!1){return{factory:n,value:e,multi:t?[]:void 0}}function GC(n){return!!n.deps}function jC(n){return n!==null&&typeof n=="object"&&typeof n.ngOnDestroy=="function"}function WC(n){return typeof n=="function"||typeof n=="object"&&n.ngMetadataName==="InjectionToken"}function Qp(n,e){for(let t of n)Array.isArray(t)?Qp(t,e):t&&lm(t)?Qp(t.\u0275providers,e):e(t)}function mn(n,e){let t;n instanceof Bo?(ac(n),t=n):t=new Zp(n);let i,r=ji(t),o=Zn(void 0);try{return e()}finally{ji(r),Zn(o)}}function q_(){return k_()!==void 0||au()!=null}var wi=0,Be=1,je=2,Bt=3,ui=4,Pn=5,jo=6,Ds=7,Ht=8,Wi=9,Ti=10,qt=11,Ns=12,Em=13,zr=14,On=15,yr=16,Wo=17,$i=18,gc=19,Mm=20,fr=21,ju=22,pr=23,Jn=24,Wu=25,Y_=26,yc=27,gn=28,X_=1,bm=6,Gr=7,vc=8,$o=9,Vt=10;function jr(n){return Array.isArray(n)&&typeof n[X_]=="object"}function di(n){return Array.isArray(n)&&n[X_]===!0}function wm(n){return(n.flags&4)!==0}function Wr(n){return n.componentOffset>-1}function $u(n){return(n.flags&1)===1}function qo(n){return!!n.template}function Ps(n){return(n[je]&512)!==0}function Yo(n){return(n[je]&256)===256}var qu=(function(n){return n[n.NONE=0]="NONE",n[n.HTML=1]="HTML",n[n.STYLE=2]="STYLE",n[n.SCRIPT=3]="SCRIPT",n[n.URL=4]="URL",n[n.RESOURCE_URL=5]="RESOURCE_URL",n[n.ATTRIBUTE_NO_BINDING=6]="ATTRIBUTE_NO_BINDING",n})(qu||{});var Yu="svg",Tm="math";function yn(n){for(;Array.isArray(n);)n=n[wi];return n}function Cm(n,e){return yn(e[n])}function Ci(n,e){return yn(e[n.index])}function Xu(n,e){return n.data[e]}function qi(n,e){let t=e[n];return jr(t)?t:t[wi]}function Zu(n){return(n[je]&128)===128}function Z_(n){return di(n[Bt])}function Yi(n,e){return e==null?null:n[e]}function Im(n){n[Wo]=0}function Am(n){n[je]&1024||(n[je]|=1024,Zu(n)&&Os(n))}function K_(n,e){for(;n>0;)e=e[zr],n--;return e}function _c(n){return!!(n[je]&5120||n[Jn]?.dirty)}function Ku(n){n[Ti].changeDetectionScheduler?.notify(8),n[je]&64&&(n[je]|=1024),_c(n)&&Os(n)}function Os(n){n[Ti].changeDetectionScheduler?.notify(0);let e=mr(n);for(;e!==null&&!(e[je]&4096||(e[je]|=4096,!Zu(e)));)e=mr(e)}function Ju(n,e){if(Yo(n))throw new Ne(911,!1);n[fr]===null&&(n[fr]=[]),n[fr].push(e)}function J_(n,e){if(n[fr]===null)return;let t=n[fr].indexOf(e);t!==-1&&n[fr].splice(t,1)}function mr(n){let e=n[Bt];return di(e)?e[Bt]:e}function Rm(n){return n[Ds]??=[]}function Dm(n){return n.cleanup??=[]}function Q_(n,e,t,i){let r=Rm(e);r.push(t),n.firstCreatePass&&Dm(n).push(i,r.length-1)}var tt={lFrame:px(null),bindingsEnabled:!0,skipHydrationRootTNode:null};var em=!1;function ex(){return tt.lFrame.elementDepthCount}function tx(){tt.lFrame.elementDepthCount++}function Nm(){tt.lFrame.elementDepthCount--}function nx(){return tt.bindingsEnabled}function ix(){return tt.skipHydrationRootTNode!==null}function Pm(n){return tt.skipHydrationRootTNode===n}function Om(){tt.skipHydrationRootTNode=null}function vt(){return tt.lFrame.lView}function Ii(){return tt.lFrame.tView}function Qu(n){return tt.lFrame.contextLView=n,n[Ht]}function ed(n){return tt.lFrame.contextLView=null,n}function fi(){let n=Lm();for(;n!==null&&n.type===64;)n=n.parent;return n}function Lm(){return tt.lFrame.currentTNode}function rx(){let n=tt.lFrame,e=n.currentTNode;return n.isParent?e:e.parent}function Ls(n,e){let t=tt.lFrame;t.currentTNode=n,t.isParent=e}function Fm(){return tt.lFrame.isParent}function ox(){tt.lFrame.isParent=!1}function km(){return em}function cc(n){let e=em;return em=n,e}function sx(n){return tt.lFrame.bindingIndex=n}function xc(){return tt.lFrame.bindingIndex++}function ax(n){let e=tt.lFrame,t=e.bindingIndex;return e.bindingIndex=e.bindingIndex+n,t}function cx(){return tt.lFrame.inI18n}function lx(n,e){let t=tt.lFrame;t.bindingIndex=t.bindingRootIndex=n,td(e)}function ux(){return tt.lFrame.currentDirectiveIndex}function td(n){tt.lFrame.currentDirectiveIndex=n}function dx(n){let e=tt.lFrame.currentDirectiveIndex;return e===-1?null:n[e]}function fx(){return tt.lFrame.currentQueryIndex}function nd(n){tt.lFrame.currentQueryIndex=n}function $C(n){let e=n[Be];return e.type===2?e.declTNode:e.type===1?n[Pn]:null}function Um(n,e,t){if(t&4){let r=e,o=n;for(;r=r.parent,r===null&&!(t&1);)if(r=$C(o),r===null||(o=o[zr],r.type&10))break;if(r===null)return!1;e=r,n=o}let i=tt.lFrame=hx();return i.currentTNode=e,i.lView=n,!0}function id(n){let e=hx(),t=n[Be];tt.lFrame=e,e.currentTNode=t.firstChild,e.lView=n,e.tView=t,e.contextLView=n,e.bindingIndex=t.bindingStartIndex,e.inI18n=!1}function hx(){let n=tt.lFrame,e=n===null?null:n.child;return e===null?px(n):e}function px(n){let e={currentTNode:null,isParent:!0,lView:null,tView:null,selectedIndex:-1,contextLView:null,elementDepthCount:0,currentNamespace:null,currentDirectiveIndex:-1,bindingRootIndex:-1,bindingIndex:-1,currentQueryIndex:0,parent:n,child:null,inI18n:!1};return n!==null&&(n.child=e),e}function mx(){let n=tt.lFrame;return tt.lFrame=n.parent,n.currentTNode=null,n.lView=null,n}var Bm=mx;function rd(){let n=mx();n.isParent=!0,n.tView=null,n.selectedIndex=-1,n.contextLView=null,n.elementDepthCount=0,n.currentDirectiveIndex=-1,n.currentNamespace=null,n.bindingRootIndex=-1,n.bindingIndex=-1,n.currentQueryIndex=0}function gx(n){return(tt.lFrame.contextLView=K_(n,tt.lFrame.contextLView))[Ht]}function $r(){return tt.lFrame.selectedIndex}function qr(n){tt.lFrame.selectedIndex=n}function yx(){let n=tt.lFrame;return Xu(n.tView,n.selectedIndex)}function Hm(){return tt.lFrame.currentNamespace}var vx=!0;function od(){return vx}function sd(n){vx=n}function tm(n,e=null,t=null,i){let r=Vm(n,e,t,i);return r.resolveInjectorInitializers(),r}function Vm(n,e=null,t=null,i,r=new Set){let o=[t||hr,G_(n)],s;return new Bo(o,e||mc(),s||null,r)}var ci=class n{static THROW_IF_NOT_FOUND=ko;static NULL=new Is;static create(e,t){if(Array.isArray(e))return tm({name:""},t,e,"");{let i=e.name??"";return tm({name:i},e.parent,e.providers,i)}}static \u0275prov=ct({token:n,providedIn:"any",factory:()=>Ke(vm)});static __NG_ELEMENT_ID__=-1},Yt=new Fe(""),li=class{static __NG_ELEMENT_ID__=qC;static __NG_ENV_ID__=e=>e},Ou=class extends li{_lView;constructor(e){super(),this._lView=e}get destroyed(){return Yo(this._lView)}onDestroy(e){let t=this._lView;return Ju(t,e),()=>J_(t,e)}};function qC(){return new Ou(vt())}var _x=!1,xx=new Fe(""),Yr=(()=>{class n{taskId=0;pendingTasks=new Set;destroyed=!1;pendingTask=new fn(!1);debugTaskTracker=oe(xx,{optional:!0});get hasPendingTasks(){return this.destroyed?!1:this.pendingTask.value}get hasPendingTasksObservable(){return this.destroyed?new ot(t=>{t.next(!1),t.complete()}):this.pendingTask}add(){!this.hasPendingTasks&&!this.destroyed&&this.pendingTask.next(!0);let t=this.taskId++;return this.pendingTasks.add(t),this.debugTaskTracker?.add(t),t}has(t){return this.pendingTasks.has(t)}remove(t){this.pendingTasks.delete(t),this.debugTaskTracker?.remove(t),this.pendingTasks.size===0&&this.hasPendingTasks&&this.pendingTask.next(!1)}ngOnDestroy(){this.pendingTasks.clear(),this.hasPendingTasks&&this.pendingTask.next(!1),this.destroyed=!0,this.pendingTask.unsubscribe()}static \u0275prov=ct({token:n,providedIn:"root",factory:()=>new n})}return n})(),nm=class extends jt{__isAsync;destroyRef=void 0;pendingTasks=void 0;constructor(e=!1){super(),this.__isAsync=e,q_()&&(this.destroyRef=oe(li,{optional:!0})??void 0,this.pendingTasks=oe(Yr,{optional:!0})??void 0)}emit(e){let t=Re(null);try{super.next(e)}finally{Re(t)}}subscribe(e,t,i){let r=e,o=t||(()=>null),s=i;if(e&&typeof e=="object"){let c=e;r=c.next?.bind(c),o=c.error?.bind(c),s=c.complete?.bind(c)}this.__isAsync&&(o=this.wrapInTimeout(o),r&&(r=this.wrapInTimeout(r)),s&&(s=this.wrapInTimeout(s)));let a=super.subscribe({next:r,error:o,complete:s});return e instanceof dn&&e.add(a),a}wrapInTimeout(e){return t=>{let i=this.pendingTasks?.add();setTimeout(()=>{try{e(t)}finally{i!==void 0&&this.pendingTasks?.remove(i)}})}}},Nn=nm;function Lu(...n){}function zm(n){let e,t;function i(){n=Lu;try{t!==void 0&&typeof cancelAnimationFrame=="function"&&cancelAnimationFrame(t),e!==void 0&&clearTimeout(e)}catch{}}return e=setTimeout(()=>{n(),i()}),typeof requestAnimationFrame=="function"&&(t=requestAnimationFrame(()=>{n(),i()})),()=>i()}function Sx(n){return queueMicrotask(()=>n()),()=>{n=Lu}}var Ex="isAngularZone",$t=class n{hasPendingMacrotasks=!1;hasPendingMicrotasks=!1;isStable=!0;onUnstable=new Nn(!1);onMicrotaskEmpty=new Nn(!1);onStable=new Nn(!1);onError=new Nn(!1);constructor(e){let{enableLongStackTrace:t=!1,shouldCoalesceEventChangeDetection:i=!1,shouldCoalesceRunChangeDetection:r=!1,scheduleInRootZone:o=_x}=e;if(typeof Zone>"u")throw new Ne(908,!1);Zone.assertZonePatched();let s=this;s._nesting=0,s._outer=s._inner=Zone.current,Zone.TaskTrackingZoneSpec&&(s._inner=s._inner.fork(new Zone.TaskTrackingZoneSpec)),t&&Zone.longStackTraceZoneSpec&&(s._inner=s._inner.fork(Zone.longStackTraceZoneSpec)),s.shouldCoalesceEventChangeDetection=!r&&i,s.shouldCoalesceRunChangeDetection=r,s.callbackScheduled=!1,s.scheduleInRootZone=o,ZC(s)}static isInAngularZone(){return typeof Zone<"u"&&Zone.current.get(Ex)===!0}static assertInAngularZone(){if(!n.isInAngularZone())throw new Ne(909,!1)}static assertNotInAngularZone(){if(n.isInAngularZone())throw new Ne(909,!1)}run(e,t,i){return this._inner.run(e,t,i)}runTask(e,t,i,r){let o=this._inner,s=o.scheduleEventTask("NgZoneEvent: "+r,e,YC,Lu,Lu);try{return o.runTask(s,t,i)}finally{o.cancelTask(s)}}runGuarded(e,t,i){return this._inner.runGuarded(e,t,i)}runOutsideAngular(e){return this._outer.run(e)}},YC={};function Gm(n){if(n._nesting==0&&!n.hasPendingMicrotasks&&!n.isStable)try{n._nesting++,n.onMicrotaskEmpty.emit(null)}finally{if(n._nesting--,!n.hasPendingMicrotasks)try{n.runOutsideAngular(()=>n.onStable.emit(null))}finally{n.isStable=!0}}}function XC(n){if(n.isCheckStableRunning||n.callbackScheduled)return;n.callbackScheduled=!0;function e(){zm(()=>{n.callbackScheduled=!1,im(n),n.isCheckStableRunning=!0,Gm(n),n.isCheckStableRunning=!1})}n.scheduleInRootZone?Zone.root.run(()=>{e()}):n._outer.run(()=>{e()}),im(n)}function ZC(n){let e=()=>{XC(n)};n._inner=n._inner.fork({name:"angular",properties:{[Ex]:!0},onInvokeTask:(t,i,r,o,s,a)=>{if(KC(a))return t.invokeTask(r,o,s,a);try{return R_(n),t.invokeTask(r,o,s,a)}finally{(n.shouldCoalesceEventChangeDetection&&o.type==="eventTask"||n.shouldCoalesceRunChangeDetection)&&e(),D_(n)}},onInvoke:(t,i,r,o,s,a,c)=>{try{return R_(n),t.invoke(r,o,s,a,c)}finally{n.shouldCoalesceRunChangeDetection&&!n.callbackScheduled&&!JC(a)&&e(),D_(n)}},onHasTask:(t,i,r,o)=>{t.hasTask(r,o),i===r&&(o.change=="microTask"?(n._hasPendingMicrotasks=o.microTask,im(n),Gm(n)):o.change=="macroTask"&&(n.hasPendingMacrotasks=o.macroTask))},onHandleError:(t,i,r,o)=>(t.handleError(r,o),n.runOutsideAngular(()=>n.onError.emit(o)),!1)})}function im(n){n._hasPendingMicrotasks||(n.shouldCoalesceEventChangeDetection||n.shouldCoalesceRunChangeDetection)&&n.callbackScheduled===!0?n.hasPendingMicrotasks=!0:n.hasPendingMicrotasks=!1}function R_(n){n._nesting++,n.isStable&&(n.isStable=!1,n.onUnstable.emit(null))}function D_(n){n._nesting--,Gm(n)}var lc=class{hasPendingMicrotasks=!1;hasPendingMacrotasks=!1;isStable=!0;onUnstable=new Nn;onMicrotaskEmpty=new Nn;onStable=new Nn;onError=new Nn;run(e,t,i){return e.apply(t,i)}runGuarded(e,t,i){return e.apply(t,i)}runOutsideAngular(e){return e()}runTask(e,t,i,r){return e.apply(t,i)}};function KC(n){return Mx(n,"__ignore_ng_zone__")}function JC(n){return Mx(n,"__scheduler_tick__")}function Mx(n,e){return!Array.isArray(n)||n.length!==1?!1:n[0]?.data?.[e]===!0}var gr=class{_console=console;handleError(e){this._console.error("ERROR",e)}};function bx(n){return QC(n)?n:new rm(n)}function QC(n){return n instanceof Error||typeof n=="object"&&n!==null&&typeof n.name=="string"&&typeof n.message=="string"}var rm=class extends Error{constructor(e){super(String(e),{cause:e}),this.name="ErrorBoundaryWrappedError"}},Xi=new Fe("",{factory:()=>{let n=oe($t),e=oe(pn),t=!1,i;return r=>{n.runOutsideAngular(()=>{e.destroyed&&!i?t?console.error("ERROR",r):setTimeout(()=>{throw r}):(i??=e.get(gr),i.handleError(r))})}}}),wx={provide:Rs,useValue:()=>{let n=oe(gr,{optional:!0})},multi:!0},eI=new Fe("",{factory:()=>{let n=oe(Yt).defaultView;if(!n)return;let e=oe(Xi),t=o=>{e(o.reason),o.preventDefault()},i=o=>{o.error?e(o.error):e(new Error(o.message,{cause:o})),o.preventDefault()},r=()=>{n.addEventListener("unhandledrejection",t),n.addEventListener("error",i)};typeof Zone<"u"?Zone.root.run(r):r(),oe(li).onDestroy(()=>{n.removeEventListener("error",i),n.removeEventListener("unhandledrejection",t)})}});function jm(){return Vr([z_(()=>{oe(eI)})])}function bn(n,e){let[t,i,r]=Dp(n,e?.equal),o=t,s=o[Mn];return o.set=i,o.update=r,o.asReadonly=Tx.bind(o),o}function Tx(){let n=this[Mn];if(n.readonlyFn===void 0){let e=()=>this();e[Mn]=n,n.readonlyFn=e}return n.readonlyFn}var Sc=new Fe("",{factory:()=>tI}),tI="ng";var ad=new Fe(""),Ec=new Fe("",{providedIn:"platform",factory:()=>"unknown"});var cd=new Fe("",{factory:()=>oe(Yt).body?.querySelector("[ngCspNonce]")?.getAttribute("ngCspNonce")||null});var ld=(()=>{class n{view;node;constructor(t,i){this.view=t,this.node=i}static __NG_ELEMENT_ID__=nI}return n})();function nI(){return new ld(vt(),fi())}var Ho=class{},Mc=new Fe("",{factory:()=>!0});var Wm=new Fe(""),ud=(()=>{class n{static \u0275prov=ct({token:n,providedIn:"root",factory:()=>new om})}return n})(),om=class{dirtyEffectCount=0;queues=new Map;add(e){this.enqueue(e),this.schedule(e)}schedule(e){e.dirty&&this.dirtyEffectCount++}remove(e){let t=e.zone,i=this.queues.get(t);i.has(e)&&(i.delete(e),e.dirty&&this.dirtyEffectCount--)}enqueue(e){let t=e.zone;this.queues.has(t)||this.queues.set(t,new Set);let i=this.queues.get(t);i.has(e)||i.add(e)}flush(){for(;this.dirtyEffectCount>0;){let e=!1;for(let[t,i]of this.queues)t===null?e||=this.flushQueue(i):e||=t.run(()=>this.flushQueue(i));e||(this.dirtyEffectCount=0)}}flushQueue(e){let t=!1;for(let i of e)i.dirty&&(this.dirtyEffectCount--,t=!0,i.run());return t}},Fu=class{constructor(e){this[Mn]=e}destroy(){this[Mn].destroy()}};function dd(n,e){let t=e?.injector??oe(ci),i=e?.manualCleanup!==!0?t.get(li):null,r,o=t.get(ld,null,{optional:!0}),s=t.get(Ho);return o!==null?(r=Ix(o.view,s,n),i instanceof Ou&&i._lView===o.view&&(i=null)):r=oI(n,t.get(ud),s),r.injector=t,i!==null&&(r.onDestroyFns=[i.onDestroy(()=>r.destroy())]),new Fu(r)}var Cx=rt(he({},Pp),{cleanupFns:void 0,zone:null,onDestroyFns:null,run(){let n=cc(!1);try{Op(this)}finally{cc(n)}},cleanup(){if(!this.cleanupFns?.length)return;let n=Re(null);try{for(;this.cleanupFns.length;)this.cleanupFns.pop()()}finally{this.cleanupFns=[],Re(n)}}}),iI=rt(he({},Cx),{consumerMarkedDirty(){this.scheduler.schedule(this),this.notifier.notify(12)},destroy(){if(Do(this),this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();this.cleanup(),this.scheduler.remove(this)}}),rI=rt(he({},Cx),{consumerMarkedDirty(){this.view[je]|=4096,Os(this.view),this.notifier.notify(13)},destroy(){if(Do(this),this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();this.cleanup(),this.view[pr]?.delete(this)}});function Ix(n,e,t){let i=Object.create(rI);return i.view=n,i.zone=typeof Zone<"u"?Zone.current:null,i.notifier=e,i.userFn=t,i.fn=Ax(i,t),n[pr]??=new Set,n[pr].add(i),i.consumerMarkedDirty(i),i}function oI(n,e,t){let i=Object.create(iI);return i.userFn=n,i.fn=Ax(i,n),i.scheduler=e,i.notifier=t,i.zone=typeof Zone<"u"?Zone.current:null,i.scheduler.add(i),i.notifier.notify(12),i}function Ax(n,e){return()=>{e(t=>(n.cleanupFns??=[]).push(t))}}var Tg=Symbol("InputSignalNode#UNSET"),cS=rt(he({},nc),{transformFn:void 0,applyValueToInputSignal(n,e){No(n,e)}});function Cg(n){return{toString:n}.toString()}var mt=(function(n){return n[n.TemplateCreateStart=0]="TemplateCreateStart",n[n.TemplateCreateEnd=1]="TemplateCreateEnd",n[n.TemplateUpdateStart=2]="TemplateUpdateStart",n[n.TemplateUpdateEnd=3]="TemplateUpdateEnd",n[n.LifecycleHookStart=4]="LifecycleHookStart",n[n.LifecycleHookEnd=5]="LifecycleHookEnd",n[n.OutputStart=6]="OutputStart",n[n.OutputEnd=7]="OutputEnd",n[n.BootstrapApplicationStart=8]="BootstrapApplicationStart",n[n.BootstrapApplicationEnd=9]="BootstrapApplicationEnd",n[n.BootstrapComponentStart=10]="BootstrapComponentStart",n[n.BootstrapComponentEnd=11]="BootstrapComponentEnd",n[n.ChangeDetectionStart=12]="ChangeDetectionStart",n[n.ChangeDetectionEnd=13]="ChangeDetectionEnd",n[n.ChangeDetectionSyncStart=14]="ChangeDetectionSyncStart",n[n.ChangeDetectionSyncEnd=15]="ChangeDetectionSyncEnd",n[n.AfterRenderHooksStart=16]="AfterRenderHooksStart",n[n.AfterRenderHooksEnd=17]="AfterRenderHooksEnd",n[n.ComponentStart=18]="ComponentStart",n[n.ComponentEnd=19]="ComponentEnd",n[n.DeferBlockStateStart=20]="DeferBlockStateStart",n[n.DeferBlockStateEnd=21]="DeferBlockStateEnd",n[n.DynamicComponentStart=22]="DynamicComponentStart",n[n.DynamicComponentEnd=23]="DynamicComponentEnd",n[n.HostBindingsUpdateStart=24]="HostBindingsUpdateStart",n[n.HostBindingsUpdateEnd=25]="HostBindingsUpdateEnd",n})(mt||{}),yd=class{previousValue;currentValue;firstChange;constructor(e,t,i){this.previousValue=e,this.currentValue=t,this.firstChange=i}isFirstChange(){return this.firstChange}};function lS(n,e,t,i){e!==null?e.applyValueToInputSignal(e,i):n[t]=i}var uS=null,Ig=(()=>{uS=Rx;let n=()=>Rx;return n.ngInherit=!0,n})();function SI(){return uS}function Rx(n){return n.type.prototype.ngOnChanges&&(n.setInput=MI),EI}function EI(){let n=dS(this),e=n?.current;if(e){let t=n.previous;if(t===Go)n.previous=e;else for(let i in e)t[i]=e[i];n.current=null,this.ngOnChanges(e)}}function MI(n,e,t,i,r){let o=this.declaredInputs[i],s=dS(n)||bI(n,{previous:Go,current:null}),a=s.current||(s.current={}),c=s.previous,l=c[o];a[o]=new yd(l&&l.currentValue,t,c===Go),lS(n,e,r,t)}var Qm="__ngSimpleChanges__";function dS(n){return Object.hasOwn(n,Qm)&&n[Qm]||null}function bI(n,e){return n[Qm]=e}var Dx=[];var bt=function(n,e=null,t){for(let i=0;i<Dx.length;i++){let r=Dx[i];r(n,e,t)}};function wI(n,e,t){let{ngOnChanges:i,ngOnInit:r,ngDoCheck:o}=e.type.prototype;if(i){let s=SI()(e);(t.preOrderHooks??=[]).push(n,s),(t.preOrderCheckHooks??=[]).push(n,s)}r&&(t.preOrderHooks??=[]).push(0-n,r),o&&((t.preOrderHooks??=[]).push(n,o),(t.preOrderCheckHooks??=[]).push(n,o))}function TI(n,e){for(let t=e.directiveStart,i=e.directiveEnd;t<i;t++){let o=n.data[t].type.prototype,{ngAfterContentInit:s,ngAfterContentChecked:a,ngAfterViewInit:c,ngAfterViewChecked:l,ngOnDestroy:u}=o;s&&(n.contentHooks??=[]).push(-t,s),a&&((n.contentHooks??=[]).push(t,a),(n.contentCheckHooks??=[]).push(t,a)),c&&(n.viewHooks??=[]).push(-t,c),l&&((n.viewHooks??=[]).push(t,l),(n.viewCheckHooks??=[]).push(t,l)),u!=null&&(n.destroyHooks??=[]).push(t,u)}}function hd(n,e,t){fS(n,e,3,t)}function pd(n,e,t,i){(n[je]&3)===t&&fS(n,e,t,i)}function $m(n,e){let t=n[je];(t&3)===e&&(t&=8191,t+=1,n[je]=t)}function fS(n,e,t,i){let r=i!==void 0?n[Wo]&65535:0,o=i??-1,s=e.length-1,a=0;for(let c=r;c<s;c++)if(typeof e[c+1]=="number"){if(a=e[c],i!=null&&a>=i)break}else e[c]<0&&(n[Wo]+=65536),(a<o||o==-1)&&(CI(n,t,e,c),n[Wo]=(n[Wo]&4294901760)+c+2),c++}function Nx(n,e){bt(mt.LifecycleHookStart,n,e);let t=Re(null);try{e.call(n)}finally{Re(t),bt(mt.LifecycleHookEnd,n,e)}}function CI(n,e,t,i){let r=t[i]<0,o=t[i+1],s=r?-t[i]:t[i],a=n[s];r?n[je]>>13<n[Wo]>>16&&(n[je]&3)===e&&(n[je]+=8192,Nx(a,o)):Nx(a,o)}var Us=-1,Tc=class{factory;name;injectImpl;resolving=!1;canSeeViewProviders;multi;componentProviders;index;providerFactory;constructor(e,t,i,r){this.factory=e,this.name=r,this.canSeeViewProviders=t,this.injectImpl=i}};function II(n){return(n.flags&8)!==0}function AI(n){return(n.flags&16)!==0}function RI(n,e,t){let i=0;for(;i<t.length;){let r=t[i];if(typeof r=="number"){if(r!==0)break;i++;let o=t[i++],s=t[i++],a=t[i++];n.setAttribute(e,s,a,o)}else{let o=r,s=t[++i];NI(o)?n.setProperty(e,o,s):n.setAttribute(e,o,s),i++}}return i}function DI(n){return n===3||n===4||n===6}function NI(n){return n.charCodeAt(0)===64}function Od(n,e){if(!(e===null||e.length===0))if(n===null||n.length===0)n=e.slice();else{let t=-1;for(let i=0;i<e.length;i++){let r=e[i];typeof r=="number"?t=r:t===0||(t===-1||t===2?Px(n,t,r,null,e[++i]):Px(n,t,r,null,null))}}return n}function Px(n,e,t,i,r){let o=0,s=n.length;if(e===-1)s=-1;else for(;o<n.length;){let a=n[o++];if(typeof a=="number"){if(a===e){s=-1;break}else if(a>e){s=o-1;break}}}for(;o<n.length;){let a=n[o];if(typeof a=="number")break;if(a===t){r!==null&&(n[o+1]=r);return}o++,r!==null&&o++}s!==-1&&(n.splice(s,0,e),o=s+1),n.splice(o++,0,t),r!==null&&n.splice(o++,0,r)}function hS(n){return n!==Us}function vd(n){return n&1048575}function PI(n){return n>>20}function _d(n,e){let t=PI(n),i=e;for(;t>0;)i=i[zr],t--;return i}var eg=!0;function Ox(n){let e=eg;return eg=n,e}var OI=256,pS=OI-1,mS=5,LI=0,Zi={};function FI(n,e,t){let i;typeof t=="string"?i=t.charCodeAt(0)||0:Object.hasOwn(t,Vo)&&(i=t[Vo]),i==null&&(i=t[Vo]=LI++);let r=i&pS,o=1<<r;e.data[n+(r>>mS)]|=o}function gS(n,e){let t=yS(n,e);if(t!==-1)return t;let i=e[Be];i.firstCreatePass&&(n.injectorIndex=e.length,qm(i.data,n),qm(e,null),qm(i.blueprint,null));let r=Ag(n,e),o=n.injectorIndex;if(hS(r)){let s=vd(r),a=_d(r,e),c=a[Be].data;for(let l=0;l<8;l++)e[o+l]=a[s+l]|c[s+l]}return e[o+8]=r,o}function qm(n,e){n.push(0,0,0,0,0,0,0,0,e)}function yS(n,e){return n.injectorIndex===-1||n.parent&&n.parent.injectorIndex===n.injectorIndex||e[n.injectorIndex+8]===null?-1:n.injectorIndex}function Ag(n,e){if(n.parent&&n.parent.injectorIndex!==-1)return n.parent.injectorIndex;let t=0,i=null,r=e;for(;r!==null;){if(i=ES(r),i===null)return Us;if(t++,r=r[zr],i.injectorIndex!==-1)return i.injectorIndex|t<<20}return Us}function kI(n,e,t){FI(n,e,t)}function vS(n,e,t){if(t&8||n!==void 0)return n;Vu(e,"NodeInjector")}function _S(n,e,t,i){if(t&8&&i===void 0&&(i=null),(t&3)===0){let r=n[Wi],o=Zn(void 0);try{return r?r.get(e,i,t&8):gm(e,i,t&8)}finally{Zn(o)}}return vS(i,e,t)}function xS(n,e,t,i=0,r){if(n!==null){if(e[je]&2048&&!(i&2)){let s=VI(n,e,t,i,Zi);if(s!==Zi)return s}let o=SS(n,e,t,i,Zi);if(o!==Zi)return o}return _S(e,t,i,r)}function SS(n,e,t,i,r){let o=BI(t);if(typeof o=="function"){if(!Um(e,n,i))return i&1?vS(r,t,i):_S(e,t,i,r);try{let s;if(s=o(i),s==null&&!(i&8))Vu(t);else return s}finally{Bm()}}else if(typeof o=="number"){let s=null,a=yS(n,e),c=Us,l=i&1?e[On][Pn]:null;for((a===-1||i&4)&&(c=a===-1?Ag(n,e):e[a+8],c===Us||!Fx(i,!1)?a=-1:(s=e[Be],a=vd(c),e=_d(c,e)));a!==-1;){let u=e[Be];if(Lx(o,a,u.data)){let d=UI(a,e,t,s,i,l);if(d!==Zi)return d}c=e[a+8],c!==Us&&Fx(i,e[Be].data[a+8]===l)&&Lx(o,a,e)?(s=u,a=vd(c),e=_d(c,e)):a=-1}}return r}function UI(n,e,t,i,r,o){let s=e[Be],a=s.data[n+8],c=i==null?Wr(a)&&eg:i!=s&&(a.type&3)!==0,l=r&1&&o===a,u=md(a,s,t,c,l);return u!==null?xd(e,s,u,a,r):Zi}function md(n,e,t,i,r){let o=n.providerIndexes,s=e.data,a=o&1048575,c=n.directiveStart,l=n.directiveEnd,u=o>>20,d=i?a:a+u,f=r?a+u:l;for(let h=d;h<f;h++){let g=s[h];if(h<c&&t===g||h>=c&&g.type===t)return h}if(r){let h=s[c];if(h&&qo(h)&&h.type===t)return c}return null}function xd(n,e,t,i,r){let o=n[t],s=e.data;if(o instanceof Tc){let a=o;if(a.resolving)throw mm("");let c=Ox(a.canSeeViewProviders);a.resolving=!0;let l=s[t].type||s[t],u,d=a.injectImpl?Zn(a.injectImpl):null,f=Um(n,i,0),h=Re(null);try{o=n[t]=a.factory(void 0,r,s,n,i),e.firstCreatePass&&t>=i.directiveStart&&wI(t,s[t],e)}finally{Re(h),d!==null&&Zn(d),Ox(c),a.resolving=!1,Bm()}}return o}function BI(n){if(typeof n=="string")return n.charCodeAt(0)||0;let e=Object.hasOwn(n,Vo)?n[Vo]:void 0;return typeof e=="number"?e>=0?e&pS:HI:e}function Lx(n,e,t){let i=1<<n;return!!(t[e+(n>>mS)]&i)}function Fx(n,e){return!(n&2)&&!(n&1&&e)}var vr=class{_tNode;_lView;constructor(e,t){this._tNode=e,this._lView=t}get(e,t,i){return xS(this._tNode,this._lView,e,Uo(i),t)}};function HI(){return new vr(fi(),vt())}function VI(n,e,t,i,r){let o=n,s=e,a=i&1?e[On][Pn]:null;for(;o!==null&&s!==null&&s[je]&2048&&!Ps(s);){let c=SS(o,s,t,i|2,Zi);if(c!==Zi)return c;if(i&=-5,i&1&&o===a)return r;let l=o.parent;if(!l){let u=s[Mm];if(u){let d=u.get(t,Zi,i);if(d!==Zi)return d}l=ES(s),s=s[zr]}o=l}return r}function ES(n){let e=n[Be],t=e.type;return t===2?e.declTNode:t===1?n[Pn]:null}function on(n){return{token:n.token,providedIn:n.autoProvided===!1?null:"root",factory:n.factory,value:void 0}}function zI(){return zs(fi(),vt())}function zs(n,e){return new Gs(Ci(n,e))}var Gs=(()=>{class n{nativeElement;constructor(t){this.nativeElement=t}static __NG_ELEMENT_ID__=zI}return n})();function GI(n){return n instanceof Gs?n.nativeElement:n}function jI(){return this._results[Symbol.iterator]()}var Sd=class{_emitDistinctChangesOnly;dirty=!0;_onDirty=void 0;_results=[];_changesDetected=!1;_changes=void 0;length=0;first=void 0;last=void 0;get changes(){return this._changes??=new jt}constructor(e=!1){this._emitDistinctChangesOnly=e}get(e){return this._results[e]}map(e){return this._results.map(e)}filter(e){return this._results.filter(e)}find(e){return this._results.find(e)}reduce(e,t){return this._results.reduce(e,t)}forEach(e){this._results.forEach(e)}some(e){return this._results.some(e)}toArray(){return this._results.slice()}toString(){return this._results.toString()}reset(e,t){this.dirty=!1;let i=B_(e);(this._changesDetected=!U_(this._results,i,t))&&(this._results=i,this.length=i.length,this.last=i[this.length-1],this.first=i[0])}notifyOnChanges(){this._changes!==void 0&&(this._changesDetected||!this._emitDistinctChangesOnly)&&this._changes.next(this)}onDirty(e){this._onDirty=e}setDirty(){this.dirty=!0,this._onDirty?.()}destroy(){this._changes!==void 0&&(this._changes.complete(),this._changes.unsubscribe())}[Symbol.iterator]=jI};function WI(n){let e=n.nextSibling;if(e&&n!==e.previousSibling)throw $I(e);return e}function $I(n){return new Error(`Action failed because the element is clobbered: ${n.outerHTML}`)}function MS(n){return(n.flags&128)===128}var Rg=(function(n){return n[n.OnPush=0]="OnPush",n[n.Eager=1]="Eager",n[n.Default=1]="Default",n})(Rg||{}),bS=new Map,qI=0;function YI(){return qI++}function XI(n){bS.set(n[gc],n)}function tg(n){bS.delete(n[gc])}var kx="__ngContext__";function Bs(n,e){jr(e)?(n[kx]=e[gc],XI(e)):n[kx]=e}function wS(n){return CS(n[Ns])}function TS(n){return CS(n[ui])}function CS(n){for(;n!==null&&!di(n);)n=n[ui];return n}var ng;function Dg(n){ng=n}function IS(){if(ng!==void 0)return ng;if(typeof document<"u")return document;throw new Ne(210,!1)}var AS="r";var RS="di";var DS=!1,NS=new Fe("",{factory:()=>DS});var Ux=new WeakMap;function ZI(n,e){if(n==null||typeof n!="object")return;let t=Ux.get(n);t||(t=new WeakSet,Ux.set(n,t)),t.add(e)}var KI=(n,e,t,i)=>{};function JI(n,e,t,i){KI(n,e,t,i)}function Ng(n){return(n.flags&32)===32}var QI=()=>null;function ig(n,e,t=!1){return QI(n,e,t)}function PS(n,e){let t=n.contentQueries;if(t!==null){let i=Re(null);try{for(let r=0;r<t.length;r+=2){let o=t[r],s=t[r+1];if(s!==-1){let a=n.data[s];nd(o),a.contentQueries(2,e[s],s)}}}finally{Re(i)}}}function rg(n,e,t){nd(0);let i=Re(null);try{e(n,t)}finally{Re(i)}}function OS(n,e,t){if(wm(e)){let i=Re(null);try{let r=e.directiveStart,o=e.directiveEnd;for(let s=r;s<o;s++){let a=n.data[s];if(a.contentQueries){let c=t[s];a.contentQueries(1,c,s)}}}finally{Re(i)}}}var Ri=(function(n){return n[n.Emulated=0]="Emulated",n[n.None=2]="None",n[n.ShadowDom=3]="ShadowDom",n[n.ExperimentalIsolatedShadowDom=4]="ExperimentalIsolatedShadowDom",n})(Ri||{}),Ed=class{changingThisBreaksApplicationSecurity;constructor(e){this.changingThisBreaksApplicationSecurity=e}toString(){return`SafeValue must use [property]=binding: ${this.changingThisBreaksApplicationSecurity}`}};function Cc(n){return n instanceof Ed?n.changingThisBreaksApplicationSecurity:n}function LS(n,e){let t=FS(n);if(t!=null&&t!==e){if(t==="ResourceURL"&&e==="URL")return!0;throw new Error(`Required a safe ${e}, got a ${t} (see ${sm})`)}return t===e}function FS(n){return n instanceof Ed&&n.getTypeName()||null}var eA={"http://www.w3.org/2000/svg":Yu,"http://www.w3.org/1998/Math/MathML":Tm};var tA=/^(?!javascript:)(?:[a-z0-9+.-]+:|[^&:\/?#]*(?:[\/?#]|$))/i;function kS(n){return n=String(n),n.match(tA)?n:"unsafe:"+n}function nA(n,e){return n.createText(e)}function iA(n,e,t){n.setValue(e,t)}function US(n,e,t){return n.createElement(e,t)}function Xo(n,e,t,i,r){n.insertBefore(e,t,i,r)}function BS(n,e,t){n.appendChild(e,t)}function Bx(n,e,t,i,r){i!==null?Xo(n,e,t,i,r):BS(n,e,t)}function HS(n,e,t,i){n.removeChild(null,e,t,i)}function rA(n,e,t){n.setAttribute(e,"style",t)}function oA(n,e,t){t===""?n.removeAttribute(e,"class"):n.setAttribute(e,"class",t)}function VS(n,e,t){let{mergedAttrs:i,classes:r,styles:o}=t;i!==null&&RI(n,e,i),r!==null&&oA(n,e,r),o!==null&&rA(n,e,o)}function Ld(n){let e=sA();return e?e.sanitize(qu.URL,n)||"":LS(n,"URL")?Cc(n):kS(pm(n))}function sA(){let n=vt();return n&&n[Ti].sanitizer}function aA(n){return n instanceof Function?n():n}function cA(n,e,t){let i=n.length;for(;;){let r=n.indexOf(e,t);if(r===-1)return r;if(r===0||n.charCodeAt(r-1)<=32){let o=e.length;if(r+o===i||n.charCodeAt(r+o)<=32)return r}t=r+1}}var zS="ng-template";function lA(n,e,t,i){let r=0;if(i){for(;r<e.length&&typeof e[r]=="string";r+=2)if(e[r]==="class"&&cA(e[r+1].toLowerCase(),t,0)!==-1)return!0}else if(Pg(n))return!1;if(r=e.indexOf(1,r),r>-1){let o;for(;++r<e.length&&typeof(o=e[r])=="string";)if(o.toLowerCase()===t)return!0}return!1}function Pg(n){return n.type===4&&n.value!==zS}function uA(n,e,t){let i=n.type===4&&!t?zS:n.value;return e===i}function dA(n,e,t){let i=4,r=n.attrs,o=r!==null?pA(r):0,s=!1;for(let a=0;a<e.length;a++){let c=e[a];if(typeof c=="number"){if(!s&&!Ai(i)&&!Ai(c))return!1;if(s&&Ai(c))continue;s=!1,i=c|i&1;continue}if(!s)if(i&4){if(i=2|i&1,c!==""&&!uA(n,c,t)||c===""&&e.length===1){if(Ai(i))return!1;s=!0}}else if(i&8){if(r===null||!lA(n,r,c,t)){if(Ai(i))return!1;s=!0}}else{let l=e[++a],u=fA(c,r,Pg(n),t);if(u===-1){if(Ai(i))return!1;s=!0;continue}if(l!==""){let d;if(u>o?d="":d=r[u+1].toLowerCase(),i&2&&l!==d){if(Ai(i))return!1;s=!0}}}}return Ai(i)||s}function Ai(n){return(n&1)===0}function fA(n,e,t,i){if(e===null)return-1;let r=0;if(i||!t){let o=!1;for(;r<e.length;){let s=e[r];if(s===n)return r;if(s===3||s===6)o=!0;else if(s===1||s===2){let a=e[++r];for(;typeof a=="string";)a=e[++r];continue}else{if(s===4)break;if(s===0){r+=4;continue}}r+=o?1:2}return-1}else return mA(e,n)}function hA(n,e,t=!1){for(let i=0;i<e.length;i++)if(dA(n,e[i],t))return!0;return!1}function pA(n){for(let e=0;e<n.length;e++){let t=n[e];if(DI(t))return e}return n.length}function mA(n,e){let t=n.indexOf(4);if(t>-1)for(t++;t<n.length;){let i=n[t];if(typeof i=="number")return-1;if(i===e)return t;t++}return-1}function Hx(n,e){return n?":not("+e.trim()+")":e}function gA(n){let e=n[0],t=1,i=2,r="",o=!1;for(;t<n.length;){let s=n[t];if(typeof s=="string")if(i&2){let a=n[++t];r+="["+s+(a.length>0?'="'+a+'"':"")+"]"}else i&8?r+="."+s:i&4&&(r+=" "+s);else r!==""&&!Ai(s)&&(e+=Hx(o,r),r=""),i=s,o=o||!Ai(i);t++}return r!==""&&(e+=Hx(o,r)),e}function yA(n){return n.map(gA).join(",")}function vA(n){let e=[],t=[],i=1,r=2;for(;i<n.length;){let o=n[i];if(typeof o=="string")r===2?o!==""&&e.push(o,n[++i]):r===8&&t.push(o);else{if(!Ai(r))break;r=o}i++}return t.length&&e.push(1,...t),e}var xr={},_r=(function(n){return n[n.Important=1]="Important",n[n.DashCase=2]="DashCase",n})(_r||{}),_A;function Og(n,e){return _A(n,e)}var Lg=new Set;var $5=typeof document<"u"&&typeof document?.documentElement?.getAnimations=="function";var Md=new WeakMap;function GS(n){return n?n[zr]??n:null}var Fs=new WeakSet;function xA(n,e,t){let i=Md.get(n);if(!i||i.length===0)return;let r=e.parentNode,o=e.previousSibling,s=GS(t);for(let a=i.length-1;a>=0;a--){let{el:c,declarationView:l}=i[a],u=c.parentNode;c===e?(i.splice(a,1),Fs.add(c),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}}))):o&&c===o?(i.splice(a,1),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),c.parentNode?.removeChild(c)):u&&r&&u!==r&&(s===null||l===null||s===l)&&(i.splice(a,1),c.dispatchEvent(new CustomEvent("animationend",{detail:{cancel:!0}})),c.parentNode?.removeChild(c))}i.length===0&&Md.delete(n)}function SA(n,e,t){let i=GS(t),r=Md.get(n);r?r.some(o=>o.el===e)||r.push({el:e,declarationView:i}):Md.set(n,[{el:e,declarationView:i}])}var Fg=(function(n){return n[n.CHANGE_DETECTION=0]="CHANGE_DETECTION",n[n.AFTER_NEXT_RENDER=1]="AFTER_NEXT_RENDER",n})(Fg||{}),js=new Fe(""),Vx=new Set;function Zr(n){Vx.has(n)||(Vx.add(n),performance?.mark?.("mark_feature_usage",{detail:{feature:n}}))}var jS=(()=>{class n{impl=null;execute(){this.impl?.execute()}static \u0275prov=ct({token:n,providedIn:"root",factory:()=>new n})}return n})();var og=null,WS=null;function zx(n,e,t,i){og?.maybeQueueEnterAnimation(n,e,t,i)}function Gx(n,e,t,i){og===null?i(!1):og.runLeaveAnimationsWithCallback(n,e,t,i)}function EA(n){WS?.initViewDetachAnimations(n)}function MA(n){WS?.clearViewDetachAnimations(n)}function ks(n,e,t,i,r,o,s,a){if(r!=null){let c,l=!1;di(r)?c=r:jr(r)&&(l=!0,r=r[wi]);let u=yn(r);n===0&&i!==null?(zx(a,i,o,t),s==null?BS(e,i,u):Xo(e,i,u,s||null,!0)):n===1&&i!==null?(Xo(e,i,u,s||null,!0),xA(o,u,a),Fs.has(u)||zx(a,i,o,t)):n===2?(a?.[Y_]?.leave?.has(o.index)&&SA(o,u,a),Fs.delete(u),Gx(a,o,t,d=>{if(Fs.has(u)){Fs.delete(u);return}HS(e,u,l,d)})):n===3&&(Fs.delete(u),Gx(a,o,t,()=>{e.destroyNode(u)})),c!=null&&FA(e,n,t,c,o,i,s)}}function bA(n,e){$S(n,e),e[wi]=null,e[Pn]=null}function wA(n,e,t,i,r,o){i[wi]=r,i[Pn]=e,kd(n,i,t,1,r,o)}function $S(n,e){e[Ti].changeDetectionScheduler?.notify(9),kd(n,e,e[qt],2,null,null)}function TA(n){let e=n[Ns];if(!e)return Ym(n[Be],n);for(;e;){let t=null;if(jr(e))t=e[Ns];else{let i=e[Vt];i&&(t=i)}if(!t){for(;e&&!e[ui]&&e!==n;)jr(e)&&Ym(e[Be],e),e=e[Bt];e===null&&(e=n),jr(e)&&Ym(e[Be],e),t=e&&e[ui]}e=t}}function kg(n,e){let t=n[$o],i=t.indexOf(e);t.splice(i,1)}function Fd(n,e){if(Yo(e))return;let t=e[qt];t.destroyNode&&kd(n,e,t,3,null,null),TA(e)}function Ym(n,e){if(Yo(e))return;let t=Re(null);try{e[je]&=-129,e[je]|=256,e[Jn]&&Do(e[Jn]),IA(n,e),CA(n,e),e[Be].type===1&&e[qt].destroy();let i=e[yr];if(i!==null&&di(e[Bt])){i!==e[Bt]&&kg(i,e);let r=e[$i];r!==null&&r.detachView(n)}tg(e)}finally{Re(t)}}function CA(n,e){let t=n.cleanup,i=e[Ds];if(t!==null)for(let s=0;s<t.length-1;s+=2)if(typeof t[s]=="string"){let a=t[s+3];a>=0?i[a]():i[-a].unsubscribe(),s+=2}else{let a=i[t[s+1]];t[s].call(a)}i!==null&&(e[Ds]=null);let r=e[fr];if(r!==null){e[fr]=null;for(let s=0;s<r.length;s++){let a=r[s];a()}}let o=e[pr];if(o!==null){e[pr]=null;for(let s of o)s.destroy()}}function IA(n,e){let t;if(n!=null&&(t=n.destroyHooks)!=null)for(let i=0;i<t.length;i+=2){let r=e[t[i]];if(!(r instanceof Tc)){let o=t[i+1];if(Array.isArray(o))for(let s=0;s<o.length;s+=2){let a=r[o[s]],c=o[s+1];bt(mt.LifecycleHookStart,a,c);try{c.call(a)}finally{bt(mt.LifecycleHookEnd,a,c)}}else{bt(mt.LifecycleHookStart,r,o);try{o.call(r)}finally{bt(mt.LifecycleHookEnd,r,o)}}}}}function AA(n,e,t){if(e===null)throw new Ne(510,!1);return RA(n,e.parent,t)}function RA(n,e,t){let i=e;for(;i!==null&&i.type&168;)e=i,i=e.parent;if(i===null)return t[wi];if(Wr(i)){let{encapsulation:r}=n.data[i.directiveStart+i.componentOffset];if(r===Ri.None||r===Ri.Emulated)return null}return Ci(i,t)}function DA(n,e,t){return PA(n,e,t)}function NA(n,e,t){return n.type&40?Ci(n,t):null}var PA=NA,jx;function Ug(n,e,t,i){let r=AA(n,i,e),o=e[qt],s=i.parent||e[Pn],a=DA(s,i,e);if(r!=null)if(Array.isArray(t))for(let c=0;c<t.length;c++)Bx(o,r,t[c],a,!1);else Bx(o,r,t,a,!1);jx!==void 0&&jx(o,i,e,t,r)}function bc(n,e){if(e!==null){let t=e.type;if(t&3)return Ci(e,n);if(t&4)return sg(-1,n[e.index]);if(t&8){let i=e.child;if(i!==null)return bc(n,i);{let r=n[e.index];return di(r)?sg(-1,r):yn(r)}}else{if(t&128)return bc(n,e.next);if(t&32)return Og(e,n)()||yn(n[e.index]);{let i=qS(n,e);if(i!==null){if(Array.isArray(i))return i[0];let r=mr(n[On]);return bc(r,i)}else return bc(n,e.next)}}}return null}function qS(n,e){if(e!==null){let i=n[On][Pn],r=e.projection;return i.projection[r]}return null}function sg(n,e){let t=Vt+n+1;if(t<e.length){let i=e[t],r=i[Be].firstChild;if(r!==null)return bc(i,r)}return e[Gr]}function Bg(n,e,t,i,r,o,s){for(;t!=null;){let a=i[Wi];if(t.type===128){t=t.next;continue}let c=i[t.index],l=t.type;if(s&&e===0&&(c&&Bs(yn(c),i),t.flags|=2),!Ng(t))if(l&8)Bg(n,e,t.child,i,r,o,!1),ks(e,n,a,r,c,t,o,i);else if(l&32){let u=Og(t,i),d;for(;d=u();)ks(e,n,a,r,d,t,o,i);ks(e,n,a,r,c,t,o,i)}else l&16?LA(n,e,i,t,r,o):ks(e,n,a,r,c,t,o,i);t=s?t.projectionNext:t.next}}function kd(n,e,t,i,r,o){n.type===3?OA(t,i,e,r,o):Bg(t,i,n.firstChild,e,r,o,!1)}function OA(n,e,t,i,r){let s=t[Be].firstChild,a=s.next,c=yn(t[s.index]),l=yn(t[a.index]),u=a.index+1,d=t[u];if(e===1||e===0)i!==null&&(d&&d.hasChildNodes()?Xo(n,i,d,r,!0):(Xo(n,i,c,r,!0),Xo(n,i,l,r,!0)));else if(e===2){if(d||(d=document.createDocumentFragment(),t[u]=d),c&&c.parentNode===d)return;let f=c;for(;f!==null;){let h=f.nextSibling;if(d.appendChild(f),f===l)break;f=h}}}function LA(n,e,t,i,r,o){let s=t[On],c=s[Pn].projection[i.projection];if(Array.isArray(c))for(let l=0;l<c.length;l++){let u=c[l];ks(e,n,t[Wi],r,u,i,o,t)}else{let l=c,u=s[Bt];MS(i)&&(l.flags|=128),Bg(n,e,l,u,r,o,!0)}}function FA(n,e,t,i,r,o,s){let a=i[Gr],c=yn(i);if(a!==c&&ks(e,n,t,o,a,r,s),(i[je]&4)===0)for(let l=Vt;l<i.length;l++){let u=i[l];kd(u[Be],u,n,e,o,a)}}function kA(n,e,t,i,r){if(e)r?n.addClass(t,i):n.removeClass(t,i);else{let o=i.indexOf("-")===-1?void 0:_r.DashCase;r==null?n.removeStyle(t,i,o):(typeof r=="string"&&r.endsWith("!important")&&(r=r.slice(0,-10),o|=_r.Important),n.setStyle(t,i,r,o))}}function Hg(n,e,t,i,r,o,s,a,c,l,u){let d=gn+i,f=d+r,h=UA(d,f),g=typeof l=="function"?l():l;return h[Be]={type:n,blueprint:h,template:t,queries:null,viewQuery:a,declTNode:e,data:h.slice().fill(null,d),bindingStartIndex:d,expandoStartIndex:f,hostBindingOpCodes:null,firstCreatePass:!0,firstUpdatePass:!0,staticViewQueries:!1,staticContentQueries:!1,preOrderHooks:null,preOrderCheckHooks:null,contentHooks:null,contentCheckHooks:null,viewHooks:null,viewCheckHooks:null,destroyHooks:null,cleanup:null,contentQueries:null,components:null,directiveRegistry:typeof o=="function"?o():o,pipeRegistry:typeof s=="function"?s():s,firstChild:null,schemas:c,consts:g,incompleteFirstPass:!1,ssrId:u}}function UA(n,e){let t=[];for(let i=0;i<e;i++)t.push(i<n?null:xr);return t}function BA(n){let e=n.tView;return e===null||e.incompleteFirstPass?n.tView=Hg(1,null,n.template,n.decls,n.vars,n.directiveDefs,n.pipeDefs,n.viewQuery,n.schemas,n.consts,n.id):e}function Vg(n,e,t,i,r,o,s,a,c,l,u){let d=e.blueprint.slice();return d[wi]=r,d[je]=i|4|128|8|64|1024,(l!==null||n&&n[je]&2048)&&(d[je]|=2048),Im(d),d[Bt]=d[zr]=n,d[Ht]=t,d[Ti]=s||n&&n[Ti],d[qt]=a||n&&n[qt],d[Wi]=c||n&&n[Wi]||null,d[Pn]=o,d[gc]=YI(),d[jo]=u,d[Mm]=l,d[On]=e.type==2?n[On]:d,d}function HA(n,e,t){let i=Ci(e,n),r=BA(t),o=n[Ti].rendererFactory,s=zg(n,Vg(n,r,null,YS(t),i,e,null,o.createRenderer(i,t),null,null,null));return n[e.index]=s}function YS(n){let e=16;return n.onPush&&(e=64),e}function XS(n,e,t,i){if(t===0)return-1;let r=e.length;for(let o=0;o<t;o++)e.push(i),n.blueprint.push(i),n.data.push(null);return r}function zg(n,e){return n[Ns]?n[Em][ui]=e:n[Ns]=e,n[Em]=e,e}function Zt(n=1){ZS(Ii(),vt(),$r()+n,!1)}function ZS(n,e,t,i){if(!i)if((e[je]&3)===3){let o=n.preOrderCheckHooks;o!==null&&hd(e,o,t)}else{let o=n.preOrderHooks;o!==null&&pd(e,o,0,t)}qr(t)}var Ud=(function(n){return n[n.None=0]="None",n[n.SignalBased=1]="SignalBased",n[n.HasDecoratorInputTransform=2]="HasDecoratorInputTransform",n})(Ud||{});function ag(n,e,t,i){let r=Re(null);try{let[o,s,a]=n.inputs[t],c=null;(s&Ud.SignalBased)!==0&&(c=e[o][Mn]),c!==null&&c.transformFn!==void 0?i=c.transformFn(i):a!==null&&(i=a.call(e,i)),n.setInput!==null?n.setInput(e,c,i,t,o):lS(e,c,o,i)}finally{Re(r)}}function KS(n,e,t,i,r){let o=$r(),s=i&2;try{qr(-1),s&&e.length>gn&&ZS(n,e,gn,!1);let a=s?mt.TemplateUpdateStart:mt.TemplateCreateStart;bt(a,r,t),t(i,r)}finally{qr(o);let a=s?mt.TemplateUpdateEnd:mt.TemplateCreateEnd;bt(a,r,t)}}function VA(n,e,t){JS(n,e,t),(t.flags&64)===64&&QS(n,e,t)}function Gg(n,e,t=Ci){let i=e.localNames;if(i!==null){let r=e.index+1;for(let o=0;o<i.length;o+=2){let s=i[o+1],a=s===-1?t(e,n):n[s];n[r++]=a}}}function zA(n,e,t,i){let o=i.get(NS,DS)||t===Ri.ShadowDom||t===Ri.ExperimentalIsolatedShadowDom,s=n.selectRootElement(e,o);return GA(s),s}function GA(n){jA(n)}var jA=()=>null;function WA(n,e,t,i,r,o){if(n.type&3){let s=Ci(n,e);i=o!=null?o(i,n.value||"",t):i,i=$A(t,s,i),r.setProperty(s,t,i)}else n.type&12}function $A(n,e,t,i=!1){return n==="src"&&(e.tagName==="IMG"||e.tagName==="VIDEO")?t==null?i?t:"":Cc(t):t}function JS(n,e,t){let i=t.directiveStart,r=t.directiveEnd;Wr(t)&&HA(e,t,n.data[i+t.componentOffset]),n.firstCreatePass||gS(t,e);let o=t.initialInputs;for(let s=i;s<r;s++){let a=n.data[s],c=xd(e,n,s,t);if(Bs(c,e),o!==null&&XA(e,s-i,c,a,t,o),qo(a)){let l=qi(t.index,e);l[Ht]=xd(e,n,s,t)}}}function QS(n,e,t){let i=t.directiveStart,r=t.directiveEnd,o=t.index,s=ux();try{qr(o);for(let a=i;a<r;a++){let c=n.data[a],l=e[a];td(a),(c.hostBindings!==null||c.hostVars!==0||c.hostAttrs!==null)&&qA(c,l)}}finally{qr(-1),td(s)}}function qA(n,e){n.hostBindings!==null&&n.hostBindings(1,e)}function YA(n,e){let t=n.directiveRegistry,i=null;if(t)for(let r=0;r<t.length;r++){let o=t[r];hA(e,o.selectors,!1)&&(i??=[],qo(o)?i.unshift(o):i.push(o))}return i}function XA(n,e,t,i,r,o){let s=o[e];if(s!==null)for(let a=0;a<s.length;a+=2){let c=s[a],l=s[a+1];ag(i,t,c,l)}}function eE(n,e,t,i,r){let o=gn+t,s=e[Be],a=r(s,e,n,i,t);e[o]=a,Ls(n,!0);let c=n.type===2;return c?(VS(e[qt],a,n),(ex()===0||$u(n))&&Bs(a,e),tx()):Bs(a,e),od()&&(!c||!Ng(n))&&Ug(s,e,a,n),n}function tE(n){let e=n;return Fm()?ox():(e=e.parent,Ls(e,!1)),e}function ZA(n,e){let t=n[Wi];if(!t)return;let i;try{i=t.get(Xi,null)}catch{i=null}i?.(e)}function nE(n,e,t,i,r){let o=n.inputs?.[i],s=n.hostDirectiveInputs?.[i],a=!1;if(s)for(let c=0;c<s.length;c+=2){let l=s[c],u=s[c+1],d=e.data[l];ag(d,t[l],u,r),a=!0}if(o)for(let c of o){let l=t[c],u=e.data[c];ag(u,l,i,r),a=!0}return a}function KA(n,e){let t=qi(e,n),i=t[Be];JA(i,t);let r=t[wi];r!==null&&t[jo]===null&&(t[jo]=ig(r,t[Wi])),bt(mt.ComponentStart);try{jg(i,t,t[Ht])}finally{bt(mt.ComponentEnd,t[Ht])}}function JA(n,e){for(let t=e.length;t<n.blueprint.length;t++)e.push(n.blueprint[t])}function jg(n,e,t){id(e);try{let i=n.viewQuery;i!==null&&rg(1,i,t);let r=n.template;r!==null&&KS(n,e,r,1,t),n.firstCreatePass&&(n.firstCreatePass=!1),e[$i]?.finishViewCreation(n),n.staticContentQueries&&PS(n,e),n.staticViewQueries&&rg(2,n.viewQuery,t);let o=n.components;o!==null&&QA(e,o)}catch(i){throw n.firstCreatePass&&(n.incompleteFirstPass=!0,n.firstCreatePass=!1),i}finally{e[je]&=-5,rd()}}function QA(n,e){for(let t=0;t<e.length;t++)KA(n,e[t])}function Bd(n,e,t,i){let r=Re(null);try{let o=e.tView,s=Vg(n,o,t,16,null,e,null,null,i?.injector??null,i?.embeddedViewInjector??null,i?.dehydratedView??null),a=n[e.index];s[yr]=a;let c=n[$i];return c!==null&&(s[$i]=c.createEmbeddedView(o)),jg(o,s,t),s}finally{Re(r)}}function Ic(n,e){return!e||e.firstChild===null||MS(n)}function Ac(n,e,t,i,r=!1){if(n.type===3){let o=n.firstChild,s=o.next,a=yn(e[o.index]),c=yn(e[s.index]),l=a;for(;l!==null&&(i.push(l),l!==c);)l=l.nextSibling;return i}for(;t!==null;){if(t.type===128){t=r?t.projectionNext:t.next;continue}let o=e[t.index];if(o!==null)if(di(o)){let a=o[Gr];a!==o[wi]&&i.push(yn(o)),o[je]&4||iE(o,i),i.push(a)}else i.push(yn(o));let s=t.type;if(s&8)Ac(n,e,t.child,i);else if(s&32){let a=Og(t,e),c;for(;c=a();)i.push(c)}else if(s&16){let a=qS(e,t);if(Array.isArray(a))i.push(...a);else{let c=mr(e[On]);Ac(c[Be],c,a,i,!0)}}t=r?t.projectionNext:t.next}return i}function iE(n,e){for(let t=Vt;t<n.length;t++){let i=n[t],r=i[Be].firstChild;r!==null&&Ac(i[Be],i,r,e)}}function rE(n){if(n[Wu]!==null){for(let e of n[Wu])e.impl.addSequence(e);n[Wu].length=0}}var oE=[];function eR(n){return n[Jn]??tR(n)}function tR(n){let e=oE.pop()??Object.create(iR);return e.lView=n,e}function nR(n){n.lView[Jn]!==n&&(n.lView=null,oE.push(n))}var iR=rt(he({},Io),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{Os(n.lView)},consumerOnSignalRead(){this.lView[Jn]=this}});function rR(n){let e=n[Jn]??Object.create(oR);return e.lView=n,e}var oR=rt(he({},Io),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{let e=mr(n.lView);for(;e&&!sE(e[Be]);)e=mr(e);e&&Am(e)},consumerOnSignalRead(){this.lView[Jn]=this}});function sE(n){return n.type!==2}function aE(n){if(n[pr]===null)return;let e=!0;for(;e;){let t=!1;for(let i of n[pr])if(i.dirty&&(t=!0,i.zone===null||Zone.current===i.zone?i.run():i.zone.run(()=>i.run()),n[pr]===null))return;e=t&&!!(n[je]&4096)}}var sR=100;function cE(n,e=0){let i=n[Ti].rendererFactory,r=!1;r||i.begin?.();try{aR(n,e)}finally{r||i.end?.()}}function aR(n,e){let t=km();try{cc(!0),cg(n,e);let i=0;for(;_c(n);){if(i===sR)throw new Ne(103,!1);i++,cg(n,1)}}finally{cc(t)}}function cR(n,e,t,i){if(Yo(e))return;let r=e[je],o=!1,s=!1;id(e);let a=!0,c=null,l=null;o||(sE(n)?(l=eR(e),c=Ro(l)):ru()===null?(a=!1,l=rR(e),c=Ro(l)):e[Jn]&&(Do(e[Jn]),e[Jn]=null));try{Im(e),sx(n.bindingStartIndex),t!==null&&KS(n,e,t,2,i);let u=(r&3)===3;if(!o)if(u){let h=n.preOrderCheckHooks;h!==null&&hd(e,h,null)}else{let h=n.preOrderHooks;h!==null&&pd(e,h,0,null),$m(e,0)}if(s||lR(e),aE(e),uE(e,0),n.contentQueries!==null&&PS(n,e),!o)if(u){let h=n.contentCheckHooks;h!==null&&hd(e,h)}else{let h=n.contentHooks;h!==null&&pd(e,h,1),$m(e,1)}dR(n,e);let d=n.components;d!==null&&fE(e,d,0);let f=n.viewQuery;if(f!==null&&rg(2,f,i),!o)if(u){let h=n.viewCheckHooks;h!==null&&hd(e,h)}else{let h=n.viewHooks;h!==null&&pd(e,h,2),$m(e,2)}if(n.firstUpdatePass===!0&&(n.firstUpdatePass=!1),e[ju]){for(let h of e[ju])h();e[ju]=null}o||(rE(e),e[je]&=-73)}catch(u){lE(e,u,!o)}finally{l!==null&&(gs(l,c),a&&nR(l)),rd()}}function lE(n,e,t=!1){let i=!1,r=e,o=n,s=Re(null);try{for(;o!==null;){if(di(o)){o=o[Bt];continue}let a=o[yc];if(a)try{let c=n[On][Ht],l=c?.constructor,u={declarationInstance:c,declarationType:l,caughtBy:a},d=Re(null);try{a(bx(r),u)}finally{Re(d)}i=!0;break}catch(c){r=c}o=o[Bt]}}finally{Re(s)}if(!i)throw t&&Os(n),r}function uE(n,e){for(let t=wS(n);t!==null;t=TS(t))for(let i=Vt;i<t.length;i++){let r=t[i];dE(r,e)}}function lR(n){for(let e=wS(n);e!==null;e=TS(e)){if(!(e[je]&2))continue;let t=e[$o];for(let i=0;i<t.length;i++){let r=t[i];Am(r)}}}function uR(n,e,t){bt(mt.ComponentStart);let i=qi(e,n);try{dE(i,t)}finally{bt(mt.ComponentEnd,i[Ht])}}function dE(n,e){Zu(n)&&cg(n,e)}function cg(n,e){let i=n[Be],r=n[je],o=n[Jn],s=!!(e===0&&r&16);if(s||=!!(r&64&&e===0),s||=!!(r&1024),s||=!!(o?.dirty&&ec(o)),s||=!1,o&&(o.dirty=!1),n[je]&=-5121,s)cR(i,n,i.template,n[Ht]);else if(r&4096){let a=Re(null);try{try{aE(n)}catch(l){lE(n,l,!0)}uE(n,1);let c=i.components;c!==null&&fE(n,c,1),rE(n)}finally{Re(a)}}}function fE(n,e,t){for(let i=0;i<e.length;i++)uR(n,e[i],t)}function dR(n,e){let t=n.hostBindingOpCodes;if(t!==null)try{for(let i=0;i<t.length;i++){let r=t[i];if(r<0)qr(~r);else{let o=r,s=t[++i],a=t[++i];lx(s,o);let c=e[o];bt(mt.HostBindingsUpdateStart,c);try{a(2,c)}finally{bt(mt.HostBindingsUpdateEnd,c)}}}}finally{qr(-1)}}function Wg(n,e){let t=km()?64:1088;for(n[Ti].changeDetectionScheduler?.notify(e);n;){n[je]|=t;let i=mr(n);if(Ps(n)&&!i)return n;n=i}return null}function hE(n,e,t,i){return[n,!0,0,e,null,i,null,t,null,null]}function pE(n,e){let t=Vt+e;if(t<n.length)return n[t]}function Hd(n,e,t,i=!0){let r=e[Be];if(fR(r,e,n,t),i){let s=sg(t,n),a=e[qt],c=a.parentNode(n[Gr]);c!==null&&wA(r,n[Pn],a,e,c,s)}let o=e[jo];o!==null&&o.firstChild!==null&&(o.firstChild=null)}function mE(n,e){let t=Rc(n,e);return t!==void 0&&Fd(t[Be],t),t}function Rc(n,e){if(n.length<=Vt)return;let t=Vt+e,i=n[t];if(i){let r=i[yr];r!==null&&r!==n&&kg(r,i),e>0&&(n[t-1][ui]=i[ui]);let o=hc(n,Vt+e);bA(i[Be],i);let s=o[$i];s!==null&&s.detachView(o[Be]),i[Bt]=null,i[ui]=null,i[je]&=-129}return i}function fR(n,e,t,i){let r=Vt+i,o=t.length;i>0&&(t[r-1][ui]=e),i<o-Vt?(e[ui]=t[r],ym(t,Vt+i,e)):(t.push(e),e[ui]=null),e[Bt]=t;let s=e[yr];s!==null&&t!==s&&gE(s,e);let a=e[$i];a!==null&&a.insertView(n),Ku(e),e[je]|=128}function gE(n,e){let t=n[$o],i=e[Bt];if(jr(i))n[je]|=2;else{let r=i[Bt][On];e[On]!==r&&(n[je]|=2)}t===null?n[$o]=[e]:t.push(e)}var Xr=class{_lView;_cdRefInjectingView;_appRef=null;_attachedToViewContainer=!1;exhaustive;get rootNodes(){let e=this._lView,t=e[Be];return Ac(t,e,t.firstChild,[])}constructor(e,t){this._lView=e,this._cdRefInjectingView=t}get context(){return this._lView[Ht]}set context(e){this._lView[Ht]=e}get destroyed(){return Yo(this._lView)}destroy(){if(this._appRef)this._appRef.detachView(this);else if(this._attachedToViewContainer){let e=this._lView[Bt];if(di(e)){let t=e[vc],i=t?t.indexOf(this):-1;i>-1&&(Rc(e,i),hc(t,i))}this._attachedToViewContainer=!1}Fd(this._lView[Be],this._lView)}onDestroy(e){Ju(this._lView,e)}markForCheck(){Wg(this._cdRefInjectingView||this._lView,4)}detach(){this._lView[je]&=-129}reattach(){Ku(this._lView),this._lView[je]|=128}detectChanges(){this._lView[je]|=1024,cE(this._lView)}checkNoChanges(){}attachToViewContainerRef(){if(this._appRef)throw new Ne(902,!1);this._attachedToViewContainer=!0}detachFromAppRef(){this._appRef=null;let e=Ps(this._lView),t=this._lView[yr];t!==null&&!e&&kg(t,this._lView),$S(this._lView[Be],this._lView)}attachToAppRef(e){if(this._attachedToViewContainer)throw new Ne(902,!1);this._appRef=e;let t=Ps(this._lView),i=this._lView[yr];i!==null&&!t&&gE(i,this._lView),Ku(this._lView)}};var Dc=(()=>{class n{_declarationLView;_declarationTContainer;elementRef;static __NG_ELEMENT_ID__=hR;constructor(t,i,r){this._declarationLView=t,this._declarationTContainer=i,this.elementRef=r}get ssrId(){return this._declarationTContainer.tView?.ssrId||null}createEmbeddedView(t,i){return this.createEmbeddedViewImpl(t,i)}createEmbeddedViewImpl(t,i,r){let o=Bd(this._declarationLView,this._declarationTContainer,t,{embeddedViewInjector:i,dehydratedView:r});return new Xr(o)}}return n})();function hR(){return $g(fi(),vt())}function $g(n,e){return n.type&4?new Dc(e,n,zs(n,e)):null}function Vd(n,e,t,i,r){let o=n.data[e];if(o===null)o=pR(n,e,t,i,r),cx()&&(o.flags|=32);else if(o.type&64){o.type=t,o.value=i,o.attrs=r;let s=rx();o.injectorIndex=s===null?-1:s.injectorIndex}return Ls(o,!0),o}function pR(n,e,t,i,r){let o=Lm(),s=Fm(),a=s?o:o&&o.parent,c=n.data[e]=gR(n,a,t,e,i,r);return mR(n,c,o,s),c}function mR(n,e,t,i){n.firstChild===null&&(n.firstChild=e),t!==null&&(i?t.child==null&&e.parent!==null&&(t.child=e):t.next===null&&(t.next=e,e.prev=t))}function gR(n,e,t,i,r,o){let s=e?e.injectorIndex:-1,a=0;return ix()&&(a|=128),{type:t,index:i,insertBeforeIndex:null,injectorIndex:s,directiveStart:-1,directiveEnd:-1,directiveStylingLast:-1,componentOffset:-1,controlDirectiveIndex:-1,customControlIndex:-1,propertyBindings:null,flags:a,providerIndexes:0,value:r,namespace:Hm(),attrs:o,mergedAttrs:null,localNames:null,initialInputs:null,inputs:null,hostDirectiveInputs:null,outputs:null,hostDirectiveOutputs:null,directiveToIndex:null,tView:null,next:null,prev:null,projectionNext:null,child:null,parent:e,projection:null,styles:null,stylesWithoutHost:null,residualStyles:void 0,classes:null,classesWithoutHost:null,residualClasses:void 0,classBindings:0,styleBindings:0}}function yR(n){let e=n[bm]??[],i=n[Bt][qt],r=[];for(let o of e)o.data[RS]!==void 0?r.push(o):vR(o,i);n[bm]=r}function vR(n,e){let t=0,i=n.firstChild;if(i){let r=n.data[AS];for(;t<r;){let o=WI(i);HS(e,i,!1),i=o,t++}}}var _R=()=>null,xR=()=>null;function lg(n,e){return _R(n,e)}function yE(n,e,t){return xR(n,e,t)}var vE=class{},Zo=class{};var _E=(()=>{class n{static \u0275prov=ct({token:n,providedIn:"root",factory:()=>null})}return n})();function xE(n){return n.debugInfo?.className||n.type.name||null}var gd={},bd=class{injector;parentInjector;constructor(e,t){this.injector=e,this.parentInjector=t}get(e,t,i){let r=this.injector.get(e,gd,i);return r!==gd||t===gd?r:this.parentInjector.get(e,t,i)}};function Lc(n,e,t){if(t===xr)return!1;let i=n[e];return Object.is(i,t)?!1:(n[e]=t,!0)}function SR(n,e,t){return function i(r){let o=i.__ngNativeEl__;o!==void 0&&ZI(r,o);let s=Wr(n)?qi(n.index,e):e;Wg(s,5);let a=e[Ht],c=Wx(e,a,t,r),l=i.__ngNextListenerFn__;for(;l;)c=Wx(e,a,l,r)&&c,l=l.__ngNextListenerFn__;return c}}function Wx(n,e,t,i){let r=Re(null);try{return bt(mt.OutputStart,e,t),t(i)!==!1}catch(o){return ZA(n,o),!1}finally{bt(mt.OutputEnd,e,t),Re(r)}}function ER(n,e,t,i,r,o,s,a){let c=$u(n),l=!1,u=null;if(!i&&c&&(u=bR(e,t,o,n.index)),u!==null){let d=u.__ngLastListenerFn__||u;d.__ngNextListenerFn__=s,u.__ngLastListenerFn__=s,l=!0}else{let d=Ci(n,t),f=i?i(d):d;JI(t,f,o,a),i||(a.__ngNativeEl__=d);let h=r.listen(f,o,a);if(!MR(o)){let g=i?_=>i(yn(_[n.index])):n.index;wR(g,e,t,o,a,h,!1)}}return l}function MR(n){return n.startsWith("animation")||n.startsWith("transition")}function bR(n,e,t,i){let r=n.cleanup;if(r!=null)for(let o=0;o<r.length-1;o+=2){let s=r[o];if(s===t&&r[o+1]===i){let a=e[Ds],c=r[o+2];return a&&a.length>c?a[c]:null}typeof s=="string"&&(o+=2)}return null}function wR(n,e,t,i,r,o,s){let a=e.firstCreatePass?Dm(e):null,c=Rm(t),l=c.length;c.push(r,o),a&&a.push(i,n,l,(l+1)*(s?-1:1))}var ug=Symbol("BINDING");var Jo=new Fe("");function wd(n,e,t){let i=t?n.styles:null,r=t?n.classes:null,o=0;if(e!==null)for(let s=0;s<e.length;s++){let a=e[s];if(typeof a=="number")o=a;else if(o==1)r=am(r,a);else if(o==2){let c=a,l=e[++s];i=am(i,c+": "+l+";")}}t?n.styles=i:n.stylesWithoutHost=i,t?n.classes=r:n.classesWithoutHost=r}function SE(n,e=0){let t=vt();if(t===null)return Ke(n,e);let i=fi();return xS(i,t,Kn(n),e)}function TR(n,e,t,i,r){let o=i===null?null:{"":-1},s=r(n,t);if(s!==null){let a=s,c=null,l=null;for(let u of s)if(u.resolveHostDirectives!==null){[a,c,l]=u.resolveHostDirectives(s);break}AR(n,e,t,a,o,c,l)}o!==null&&i!==null&&CR(t,i,o)}function CR(n,e,t){let i=n.localNames=[];for(let r=0;r<e.length;r+=2){let o=t[e[r+1]];if(o==null)throw new Ne(-301,!1);i.push(e[r],o)}}function IR(n,e,t){e.componentOffset=t,(n.components??=[]).push(e.index)}function AR(n,e,t,i,r,o,s){let a=i.length,c=null;for(let f=0;f<a;f++){let h=i[f];c===null&&qo(h)&&(c=h,IR(n,t,f)),kI(gS(t,e),n,h.type)}LR(t,n.data.length,a),c?.viewProvidersResolver&&c.viewProvidersResolver(c);for(let f=0;f<a;f++){let h=i[f];h.providersResolver&&h.providersResolver(h)}let l=!1,u=!1,d=XS(n,e,a,null);a>0&&(t.directiveToIndex=new Map);for(let f=0;f<a;f++){let h=i[f];if(t.mergedAttrs=Od(t.mergedAttrs,h.hostAttrs),DR(n,t,e,d,h),OR(d,h,r),s!==null&&s.has(h)){let[_,p]=s.get(h);t.directiveToIndex.set(h.type,[d,_+t.directiveStart,p+t.directiveStart])}else(o===null||!o.has(h))&&t.directiveToIndex.set(h.type,d);h.contentQueries!==null&&(t.flags|=4),(h.hostBindings!==null||h.hostAttrs!==null||h.hostVars!==0)&&(t.flags|=64);let g=h.type.prototype;!l&&(g.ngOnChanges||g.ngOnInit||g.ngDoCheck)&&((n.preOrderHooks??=[]).push(t.index),l=!0),!u&&(g.ngOnChanges||g.ngDoCheck)&&((n.preOrderCheckHooks??=[]).push(t.index),u=!0),d++}RR(n,t,o)}function RR(n,e,t){for(let i=e.directiveStart;i<e.directiveEnd;i++){let r=n.data[i];if(t===null||!t.has(r))$x(0,e,r,i),$x(1,e,r,i),Yx(e,i,!1);else{let o=t.get(r);qx(0,e,o,i),qx(1,e,o,i),Yx(e,i,!0)}}}function $x(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let o in r)if(Object.hasOwn(r,o)){let s;n===0?(s=e.inputs??={},EE(e,o)):s=e.outputs??={},s[o]??=[],s[o].push(i)}}function qx(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let o in r)if(Object.hasOwn(r,o)){let s=r[o],a;n===0?(a=e.hostDirectiveInputs??={},EE(e,s)):a=e.hostDirectiveOutputs??={},a[s]??=[],a[s].push(i,o)}}function EE(n,e){e==="class"?n.flags|=8:e==="style"&&(n.flags|=16)}function Yx(n,e,t){let{attrs:i,inputs:r,hostDirectiveInputs:o}=n;if(i===null||!t&&r===null||t&&o===null||Pg(n)){n.initialInputs??=[],n.initialInputs.push(null);return}let s=null,a=0;for(;a<i.length;){let c=i[a];if(c===0){a+=4;continue}else if(c===5){a+=2;continue}else if(typeof c=="number")break;if(!t&&Object.hasOwn(r,c)){let l=r[c];for(let u of l)if(u===e){s??=[],s.push(c,i[a+1]);break}}else if(t&&Object.hasOwn(o,c)){let l=o[c];for(let u=0;u<l.length;u+=2)if(l[u]===e){s??=[],s.push(l[u+1],i[a+1]);break}}a+=2}n.initialInputs??=[],n.initialInputs.push(s)}function DR(n,e,t,i,r){n.data[i]=r;let o=r.factory||(r.factory=Cs(r.type,!0)),s=new Tc(o,qo(r),SE,null);n.blueprint[i]=s,t[i]=s,NR(n,e,i,XS(n,t,r.hostVars,xr),r)}function NR(n,e,t,i,r){let o=r.hostBindings;if(o){let s=n.hostBindingOpCodes;s===null&&(s=n.hostBindingOpCodes=[]);let a=~e.index;PR(s)!=a&&s.push(a),s.push(t,i,o)}}function PR(n){let e=n.length;for(;e>0;){let t=n[--e];if(typeof t=="number"&&t<0)return t}return 0}function OR(n,e,t){if(t){if(e.exportAs)for(let i=0;i<e.exportAs.length;i++)t[e.exportAs[i]]=n;qo(e)&&(t[""]=n)}}function LR(n,e,t){n.flags|=1,n.directiveStart=e,n.directiveEnd=e+t,n.providerIndexes=e}function ME(n,e,t,i,r,o,s,a){let c=e[Be],l=c.consts,u=Yi(l,s),d=Vd(c,n,t,i,u);return o&&TR(c,e,d,Yi(l,a),r),d.mergedAttrs=Od(d.mergedAttrs,d.attrs),d.attrs!==null&&wd(d,d.attrs,!1),d.mergedAttrs!==null&&wd(d,d.mergedAttrs,!0),c.queries!==null&&c.queries.elementStart(c,d),d}function bE(n,e){TI(n,e),wm(e)&&n.queries.elementEnd(e)}function FR(n,e,t,i,r,o){let s=e.consts,a=Yi(s,r),c=Vd(e,n,t,i,a);if(c.mergedAttrs=Od(c.mergedAttrs,c.attrs),o!=null){let l=Yi(s,o);c.localNames=[];for(let u=0;u<l.length;u+=2)c.localNames.push(l[u],-1)}return c.attrs!==null&&wd(c,c.attrs,!1),c.mergedAttrs!==null&&wd(c,c.mergedAttrs,!0),e.queries!==null&&e.queries.elementStart(e,c),c}var qg="en-US";function kR(){return typeof $localize<"u"&&$localize.locale||qg}var Yg=new Fe("",{factory:()=>oe(Yg,{optional:!0,skipSelf:!0})||kR()});var wE=typeof ShadowRoot<"u",UR=typeof Document<"u";function BR(n){return Object.keys(n).map(e=>{let[t,i,r]=n[e],o={propName:t,templateName:e,isSignal:(i&Ud.SignalBased)!==0};return r&&(o.transform=r),o})}function HR(n){return Object.keys(n).map(e=>({propName:n[e],templateName:e}))}function VR(n,e,t){let i=e instanceof pn?e:e?.injector;return i&&n.getStandaloneInjector!==null&&(i=n.getStandaloneInjector(i)||i),i?new bd(t,i):t}function zR(n){let e=n.get(Zo,null);if(e===null)throw new Ne(407,!1);let t=n.get(_E,null),i=n.get(Ho,null),r=n.get(js,null,{optional:!0});return{rendererFactory:e,sanitizer:t,changeDetectionScheduler:i,ngReflect:!1,tracingService:r,locale:n.get(Yg,qg)}}function GR(n,e,t){let i=TE(n);return US(e,i,i==="svg"?Yu:i==="math"?Tm:t)}function jR(n){if((n&&"localName"in n&&typeof n.localName=="string"?n.localName:n?.tagName)?.toLowerCase()==="script")throw new Ne(905,!1)}function TE(n){return(n.selectors[0][0]||"div").toLowerCase()}var Nc=class{componentDef;ngModule;selector;componentType;ngContentSelectors;isBoundToModule;cachedInputs=null;cachedOutputs=null;get inputs(){return this.cachedInputs??=BR(this.componentDef.inputs),this.cachedInputs}get outputs(){return this.cachedOutputs??=HR(this.componentDef.outputs),this.cachedOutputs}constructor(e,t){this.componentDef=e,this.ngModule=t,this.componentType=e.type,this.selector=yA(e.selectors),this.ngContentSelectors=e.ngContentSelectors??[],this.isBoundToModule=!!t}create(e,t,i,r,o,s,a,c){bt(mt.DynamicComponentStart);let l=Re(null);try{let u=this.componentDef,d=VR(u,r||this.ngModule,e),f=zR(d),h=f.tracingService;return h&&h.componentCreate?h.componentCreate(xE(u),()=>this.createComponentRef(f,d,t,i,o,s,a,c)):this.createComponentRef(f,d,t,i,o,s,a,c)}finally{Re(l)}}createComponentRef(e,t,i,r,o,s,a,c){let l=this.componentDef,u=WR(r,l,s,o,c),d=e.rendererFactory.createRenderer(null,l),f=r?zA(d,r,l.encapsulation,t):GR(l,d,a??null);jR(f);let h=t.get(Jo,null),g=$R(f,()=>t.get(Yt,null)??IS());h&&h.addHost(g);let _=s?.some(Xx)||o?.some(S=>typeof S!="function"&&S.bindings.some(Xx)),p=Vg(null,u,null,512|YS(l),null,null,e,d,t,null,ig(f,t,!0));h&&wE&&g instanceof ShadowRoot&&Ju(p,()=>{h.removeHost(g)}),p[gn]=f,id(p);let m=null;try{let S=ME(gn,p,2,"#host",()=>u.directiveRegistry,!0,0);VS(d,f,S),Bs(f,p),JS(u,p,S),m=qi(S.index,p),r&&(m[jo]=ig(f,m[Wi])),(S.flags&64)===64&&QS(u,p,S),OS(u,S,p),bE(u,S),i!==void 0&&YR(S,this.ngContentSelectors,i),p[Ht]=m[Ht],jg(u,p,null)}catch(S){throw m!==null&&tg(m),tg(p),S}finally{bt(mt.DynamicComponentEnd),rd()}return new Td(this.componentType,p,!!_)}};function WR(n,e,t,i,r){let o=n?["ng-version","22.3.3"]:vA(e.selectors[0]),s=null,a=null,c=0;if(t)for(let d of t)c+=d[ug].requiredVars,d.create&&(d.targetIdx=0,(s??=[]).push(d)),d.update&&(d.targetIdx=0,(a??=[]).push(d));if(i)for(let d=0;d<i.length;d++){let f=i[d];if(typeof f!="function")for(let h of f.bindings){c+=h[ug].requiredVars;let g=d+1;h.create&&(h.targetIdx=g,(s??=[]).push(h)),h.update&&(h.targetIdx=g,(a??=[]).push(h))}}let l=[e];if(i)for(let d of i){let f=typeof d=="function"?d:d.type,h=Bu(f);l.push(h)}return Hg(0,null,qR(s,a),1,c,l,null,null,null,[o],null)}function $R(n,e){let t=n.getRootNode?.();return UR&&t instanceof Document?t.head:t&&wE&&t instanceof ShadowRoot?t:e().head}function qR(n,e){return!n&&!e?null:t=>{if(t&1&&n)for(let i of n)i.create();if(t&2&&e)for(let i of e)i.update()}}function Xx(n){let e=n[ug].kind;return e==="input"||e==="twoWay"}var Td=class extends vE{_rootLView;_hasInputBindings;instance;hostView;changeDetectorRef;componentType;location;previousInputValues=null;_tNode;constructor(e,t,i){super(),this._rootLView=t,this._hasInputBindings=i,this._tNode=Xu(t[Be],gn),this.location=zs(this._tNode,t),this.instance=qi(this._tNode.index,t)[Ht],this.hostView=this.changeDetectorRef=new Xr(t,void 0),this.componentType=e}setInput(e,t){this._hasInputBindings;let i=this._tNode;if(this.previousInputValues??=new Map,this.previousInputValues.has(e)&&Object.is(this.previousInputValues.get(e),t))return;let r=this._rootLView,o=nE(i,r[Be],r,e,t);this.previousInputValues.set(e,t);let s=qi(i.index,r);Wg(s,1)}get injector(){return new vr(this._tNode,this._rootLView)}destroy(){this.hostView.destroy()}onDestroy(e){this.hostView.onDestroy(e)}};function YR(n,e,t){let i=n.projection=[];for(let r=0;r<e.length;r++){let o=t[r];i.push(o!=null&&o.length?Array.from(o):null)}}var Ws=(()=>{class n{static __NG_ELEMENT_ID__=XR}return n})();function XR(){let n=fi();return CE(n,vt())}var dg=class n extends Ws{_lContainer;_hostTNode;_hostLView;constructor(e,t,i){super(),this._lContainer=e,this._hostTNode=t,this._hostLView=i}get element(){return zs(this._hostTNode,this._hostLView)}get injector(){return new vr(this._hostTNode,this._hostLView)}get parentInjector(){let e=Ag(this._hostTNode,this._hostLView);if(hS(e)){let t=_d(e,this._hostLView),i=vd(e),r=t[Be].data[i+8];return new vr(r,t)}else return new vr(null,this._hostLView)}clear(){for(;this.length>0;)this.remove(this.length-1)}get(e){let t=Zx(this._lContainer);return t!==null&&t[e]||null}get length(){return this._lContainer.length-Vt}createEmbeddedView(e,t,i){let r,o,s;typeof i=="number"?r=i:i!=null&&(r=i.index,o=i.injector,s=i.onError);let a=lg(this._lContainer,e.ssrId),c=e.createEmbeddedViewImpl(t||{},o,a);return s&&(c._lView[yc]=s),this.insertImpl(c,r,Ic(this._hostTNode,a)),c}createComponent(e,t,i,r,o,s,a){let c,l,u=t||{};c=u.index,i=u.injector,r=u.projectableNodes,o=u.environmentInjector||u.ngModuleRef,s=u.directives,a=u.bindings,l=u.onError;let d=new Nc(zo(e)),f=i||this.parentInjector;if(!o&&d.ngModule==null){let S=this.parentInjector.get(pn,null);S&&(o=S)}let h=zo(d.componentType??{}),g=lg(this._lContainer,h?.id??null),_=g?.firstChild??null,p=d.create(f,r,_,o,s,a,this._getHostElementNamespace());return l&&(p.hostView._lView[yc]=l),this.insertImpl(p.hostView,c,Ic(this._hostTNode,g)),p}_getHostElementNamespace(){let e=IE(this._lContainer);if(!e||e.namespaceURI==null)return null;let t=eA[e.namespaceURI]??null;return t===Yu&&e.tagName?.toLowerCase()==="foreignobject"?null:t}insert(e,t){return this.insertImpl(e,t,!0)}insertImpl(e,t,i){let r=e._lView;if(Z_(r)){let a=this.indexOf(e);if(a!==-1)this.detach(a);else{let c=r[Bt],l=new n(c,c[Pn],c[Bt]);l.detach(l.indexOf(e))}}let o=this._adjustIndex(t),s=this._lContainer;return Hd(s,r,o,i),e.attachToViewContainerRef(),ym(Xm(s),o,e),e}move(e,t){return this.insert(e,t)}indexOf(e){let t=Zx(this._lContainer);return t!==null?t.indexOf(e):-1}remove(e){let t=this._adjustIndex(e,-1),i=Rc(this._lContainer,t);i&&(hc(Xm(this._lContainer),t),Fd(i[Be],i))}detach(e){let t=this._adjustIndex(e,-1),i=Rc(this._lContainer,t);return i&&hc(Xm(this._lContainer),t)!=null?new Xr(i):null}_adjustIndex(e,t=0){return e??this.length+t}};function Zx(n){return n[vc]}function Xm(n){return n[vc]||(n[vc]=[])}function CE(n,e){let t,i=e[n.index];return di(i)?t=i:(t=hE(i,e,null,n),e[n.index]=t,zg(e,t)),KR(t,e,n,i),new dg(t,n,e)}function ZR(n,e){let t=n[qt],i=t.createComment(""),r=Ci(e,n),o=t.parentNode(r);return Xo(t,o,i,t.nextSibling(r),!1),i}function IE(n){let e=n[Bt],t=e[qt].parentNode(n[Gr]);if(t)return t;let i=n[Pn].parent;for(;i!==null&&!(i.type&2);)i=i.parent;if(i!==null)return Ci(i,e);let r=e[yr];return r===null?null:IE(r)}var KR=eD,JR=()=>!1;function QR(n,e,t){return JR(n,e,t)}function eD(n,e,t,i){if(n[Gr])return;let r;t.type&8?r=yn(i):r=ZR(e,t),n[Gr]=r}var fg=class n{queryList;matches=null;constructor(e){this.queryList=e}clone(){return new n(this.queryList)}setDirty(){this.queryList.setDirty()}},hg=class n{queries;constructor(e=[]){this.queries=e}createEmbeddedView(e){let t=e.queries;if(t!==null){let i=e.contentQueries!==null?e.contentQueries[0]:t.length,r=[];for(let o=0;o<i;o++){let s=t.getByIndex(o),a=this.queries[s.indexInDeclarationView];r.push(a.clone())}return new n(r)}return null}insertView(e){this.dirtyQueriesWithMatches(e)}detachView(e){this.dirtyQueriesWithMatches(e)}finishViewCreation(e){this.dirtyQueriesWithMatches(e)}dirtyQueriesWithMatches(e){for(let t=0;t<this.queries.length;t++)DE(e,t).matches!==null&&this.queries[t].setDirty()}},pg=class{flags;read;predicate;constructor(e,t,i=null){this.flags=t,this.read=i,typeof e=="string"?this.predicate=aD(e):this.predicate=e}},mg=class n{queries;constructor(e=[]){this.queries=e}elementStart(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].elementStart(e,t)}elementEnd(e){for(let t=0;t<this.queries.length;t++)this.queries[t].elementEnd(e)}embeddedTView(e){let t=null;for(let i=0;i<this.length;i++){let r=t!==null?t.length:0,o=this.getByIndex(i).embeddedTView(e,r);o&&(o.indexInDeclarationView=i,t!==null?t.push(o):t=[o])}return t!==null?new n(t):null}template(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].template(e,t)}getByIndex(e){return this.queries[e]}get length(){return this.queries.length}track(e){this.queries.push(e)}},gg=class n{metadata;matches=null;indexInDeclarationView=-1;crossesNgTemplate=!1;_declarationNodeIndex;_appliesToNextNode=!0;constructor(e,t=-1){this.metadata=e,this._declarationNodeIndex=t}elementStart(e,t){this.isApplyingToNode(t)&&this.matchTNode(e,t)}elementEnd(e){this._declarationNodeIndex===e.index&&(this._appliesToNextNode=!1)}template(e,t){this.elementStart(e,t)}embeddedTView(e,t){return this.isApplyingToNode(e)?(this.crossesNgTemplate=!0,this.addMatch(-e.index,t),new n(this.metadata)):null}isApplyingToNode(e){if(this._appliesToNextNode&&(this.metadata.flags&1)!==1){let t=this._declarationNodeIndex,i=e.parent;for(;i!==null&&i.type&8&&i.index!==t;)i=i.parent;return t===(i!==null?i.index:-1)}return this._appliesToNextNode}matchTNode(e,t){let i=this.metadata.predicate;if(Array.isArray(i))for(let r=0;r<i.length;r++){let o=i[r];this.matchTNodeWithReadOption(e,t,tD(t,o)),this.matchTNodeWithReadOption(e,t,md(t,e,o,!1,!1))}else i===Dc?t.type&4&&this.matchTNodeWithReadOption(e,t,-1):this.matchTNodeWithReadOption(e,t,md(t,e,i,!1,!1))}matchTNodeWithReadOption(e,t,i){if(i!==null){let r=this.metadata.read;if(r!==null)if(r===Gs||r===Ws||r===ci||r===Dc&&t.type&4)this.addMatch(t.index,-2);else{let o=md(t,e,r,!1,!1);o!==null&&this.addMatch(t.index,o)}else this.addMatch(t.index,i)}}addMatch(e,t){this.matches===null?this.matches=[e,t]:this.matches.push(e,t)}};function tD(n,e){let t=n.localNames;if(t!==null){for(let i=0;i<t.length;i+=2)if(t[i]===e)return t[i+1]}return null}function nD(n,e){return n.type&11?zs(n,e):n.type&4?$g(n,e):null}function iD(n,e,t,i){return t===-1?nD(e,n):t===-2?rD(n,e,i):xd(n,n[Be],t,e)}function rD(n,e,t){if(t===Gs)return zs(e,n);if(t===Dc)return $g(e,n);if(t===Ws)return CE(e,n);if(t===ci)return new vr(e,n)}function AE(n,e,t,i){let r=e[$i].queries[i];if(r.matches===null){let o=n.data,s=t.matches,a=[];for(let c=0;s!==null&&c<s.length;c+=2){let l=s[c];if(l<0)a.push(null);else{let u=o[l];a.push(iD(e,u,s[c+1],t.metadata.read))}}r.matches=a}return r.matches}function yg(n,e,t,i){let r=n.queries.getByIndex(t),o=r.matches;if(o!==null){let s=AE(n,e,r,t);for(let a=0;a<o.length;a+=2){let c=o[a];if(c>0)i.push(s[a/2]);else{let l=o[a+1],u=e[-c];for(let d=Vt;d<u.length;d++){let f=u[d];f[yr]===f[Bt]&&yg(f[Be],f,l,i)}if(u[$o]!==null){let d=u[$o];for(let f=0;f<d.length;f++){let h=d[f];yg(h[Be],h,l,i)}}}}}return i}function RE(n,e){return n[$i].queries[e].queryList}function oD(n,e,t){let i=new Sd((t&4)===4);return Q_(n,e,i,i.destroy),(e[$i]??=new hg).queries.push(new fg(i))-1}function sD(n,e,t){let i=Ii();return i.firstCreatePass&&(cD(i,new pg(n,e,t),-1),(e&2)===2&&(i.staticViewQueries=!0)),oD(i,vt(),e)}function aD(n){return n.split(",").map(e=>e.trim())}function cD(n,e,t){n.queries===null&&(n.queries=new mg),n.queries.track(new gg(e,t))}function DE(n,e){return n.queries.getByIndex(e)}function lD(n,e){let t=n[Be],i=DE(t,e);return i.crossesNgTemplate?yg(t,n,e,[]):AE(t,n,i,e)}function NE(n,e,t){let i,r=tc(()=>{i._dirtyCounter();let o=dD(i,n);if(e&&o===void 0)throw new Ne(-951,!1);return o});return i=r[Mn],i._dirtyCounter=bn(0),i._flatValue=void 0,r}function PE(n){return NE(!0,!1,n)}function OE(n){return NE(!0,!0,n)}function uD(n,e){let t=n[Mn];t._lView=vt(),t._queryIndex=e,t._queryList=RE(t._lView,e),t._queryList.onDirty(()=>t._dirtyCounter.update(i=>i+1))}function dD(n,e){let t=n._lView,i=n._queryIndex;if(t===void 0||i===void 0||t[je]&4)return e?void 0:hr;let r=RE(t,i),o=lD(t,i);return r.reset(o,GI),e?r.first:r._changesDetected||n._flatValue===void 0?n._flatValue=r.toArray():n._flatValue}function Fc(n){return!!n&&typeof n.then=="function"}function LE(n){return!!n&&typeof n.subscribe=="function"}var Hs=class{},zd=class{};var Cd=class extends Hs{ngModuleType;_parent;_bootstrapComponents=[];_r3Injector;instance;destroyCbs=[];constructor(e,t,i,r=!0){super(),this.ngModuleType=e,this._parent=t;let o=P_(e);this._bootstrapComponents=aA(o.bootstrap),this._r3Injector=Vm(e,t,[{provide:Hs,useValue:this},...i],dc(e),new Set(["environment"])),r&&this.resolveInjectorInitializers()}resolveInjectorInitializers(){this._r3Injector.resolveInjectorInitializers(),this.instance=this._r3Injector.get(this.ngModuleType)}get injector(){return this._r3Injector}destroy(){let e=this._r3Injector;!e.destroyed&&e.destroy(),this.destroyCbs.forEach(t=>t()),this.destroyCbs=null}onDestroy(e){this.destroyCbs.push(e)}},Id=class extends zd{moduleType;constructor(e){super(),this.moduleType=e}create(e){return new Cd(this.moduleType,e,[])}};var Pc=class extends Hs{injector;instance=null;constructor(e){super();let t=new Bo([...e.providers,{provide:Hs,useValue:this}],e.parent||mc(),e.debugName,new Set(["environment"]));this.injector=t,e.runEnvironmentInitializers&&t.resolveInjectorInitializers()}destroy(){this.injector.destroy()}onDestroy(e){this.injector.onDestroy(e)}};function kc(n,e,t=null){return new Pc({providers:n,parent:e,debugName:t,runEnvironmentInitializers:!0}).injector}var fD=(()=>{class n{_injector;cachedInjectors=new Map;constructor(t){this._injector=t}getOrCreateStandaloneInjector(t){if(!t.standalone)return null;if(!this.cachedInjectors.has(t)){let i=xm(!1,t.type),r=i.length>0?kc([i],this._injector,""):null;this.cachedInjectors.set(t,r)}return this.cachedInjectors.get(t)}ngOnDestroy(){try{for(let t of this.cachedInjectors.values())t!==null&&t.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=ct({token:n,providedIn:"environment",factory:()=>new n(Ke(pn))})}return n})();function Sr(n){return Cg(()=>{let e=FE(n),t=rt(he({},e),{decls:n.decls,vars:n.vars,template:n.template,consts:n.consts||null,ngContentSelectors:n.ngContentSelectors,onPush:n.changeDetection!==Rg.Eager,directiveDefs:null,pipeDefs:null,dependencies:e.standalone&&n.dependencies||null,getStandaloneInjector:e.standalone?r=>r.get(fD).getOrCreateStandaloneInjector(t):null,getExternalStyles:null,data:n.data||{},encapsulation:n.encapsulation||Ri.Emulated,styles:n.styles||hr,_:null,schemas:n.schemas||null,tView:null,id:""});e.standalone&&Zr("NgStandalone"),kE(t);let i=n.dependencies;return t.directiveDefs=Kx(i,hD),t.pipeDefs=Kx(i,O_),t.id=gD(t),t})}function hD(n){return zo(n)||Bu(n)}function pD(n,e){if(n==null)return Go;let t={};for(let i in n)if(Object.hasOwn(n,i)){let r=n[i],o,s,a,c;Array.isArray(r)?(a=r[0],o=r[1],s=r[2]??o,c=r[3]||null):(o=r,s=r,a=Ud.None,c=null),t[o]=[i,a,c],e[o]=s}return t}function mD(n){if(n==null)return Go;let e={};for(let t in n)Object.hasOwn(n,t)&&(e[n[t]]=t);return e}function Xg(n){return Cg(()=>{let e=FE(n);return kE(e),e})}function FE(n){let e={};return{type:n.type,providersResolver:null,viewProvidersResolver:null,factory:null,hostBindings:n.hostBindings||null,hostVars:n.hostVars||0,hostAttrs:n.hostAttrs||null,contentQueries:n.contentQueries||null,declaredInputs:e,inputConfig:n.inputs||Go,exportAs:n.exportAs||null,standalone:n.standalone??!0,selectors:n.selectors||hr,viewQuery:n.viewQuery||null,features:n.features||null,setInput:null,resolveHostDirectives:null,hostDirectives:null,controlDef:null,signalFormsInputPresence:null,inputs:pD(n.inputs,e),outputs:mD(n.outputs),debugInfo:null}}function kE(n){n.features?.forEach(e=>e(n))}function Kx(n,e){return n?()=>{let t=typeof n=="function"?n():n,i=[];for(let r of t){let o=e(r);o!==null&&i.push(o)}return i}:null}function gD(n){let e=0,t=typeof n.consts=="function"?"":n.consts,i=[n.selectors,n.ngContentSelectors,n.hostVars,n.hostAttrs,t,n.vars,n.decls,n.encapsulation,n.standalone,n.exportAs,JSON.stringify(n.inputs),JSON.stringify(n.outputs),Object.getOwnPropertyNames(n.type.prototype),!!n.contentQueries,!!n.viewQuery];for(let o of i.join("|"))e=Math.imul(31,e)+o.charCodeAt(0)<<0;return e+=2147483648,"c"+e}var UE=new Fe("");var Zg=(()=>{class n{resolve;reject;initialized=!1;done=!1;donePromise=new Promise((t,i)=>{this.resolve=t,this.reject=i});appInits=oe(UE,{optional:!0})??[];injector=oe(ci);destroyRef=oe(li);constructor(){}runInitializers(){if(this.initialized)return;let t=[];for(let r of this.appInits){if(this.destroyRef.destroyed)break;let o=mn(this.injector,r);if(Fc(o))t.push(o);else if(LE(o)){let s=new Promise((a,c)=>{let l=!1,u,d=()=>{l=!0,u?.(),u=void 0},f=o.subscribe({complete:()=>{d(),a()},error:h=>{d(),c(h)}});l||(this.destroyRef.destroyed?(f?.unsubscribe?.(),d(),a()):u=this.destroyRef.onDestroy(()=>{f?.unsubscribe?.(),d(),a()}))});t.push(s)}}let i=()=>{this.done=!0,this.resolve()};if(this.destroyRef.destroyed)t.length>0&&Promise.all(t).catch(()=>{}),this.resolve();else if(t.length===0)i();else{let r=this.destroyRef.onDestroy(()=>{this.resolve()});Promise.all(t).then(()=>{r(),this.destroyRef.destroyed||i()}).catch(o=>{r(),this.destroyRef.destroyed||this.reject(o)})}this.initialized=!0}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();function yD(n,e,t,i,r,o,s,a){if(t.firstCreatePass){n.mergedAttrs=Od(n.mergedAttrs,n.attrs);let u=n.tView=Hg(2,n,r,o,s,t.directiveRegistry,t.pipeRegistry,null,t.schemas,t.consts,null);t.queries!==null&&(t.queries.template(t,n),u.queries=t.queries.embeddedTView(n))}a&&(n.flags|=a),Ls(n,!1);let c=vD(t,e,n,i);od()&&Ug(t,e,c,n),Bs(c,e);let l=hE(c,e,c,n);e[i+gn]=l,zg(e,l),QR(l,n,e)}function Ad(n,e,t,i,r,o,s,a,c,l,u){let d=t+gn,f;if(e.firstCreatePass){if(f=Vd(e,d,4,s||null,a||null),l!=null){let h=Yi(e.consts,l);f.localNames=[];for(let g=0;g<h.length;g+=2)f.localNames.push(h[g],-1)}}else f=e.data[d];return yD(f,n,e,t,i,r,o,c),l!=null&&Gg(n,f,u),f}var vD=_D;function _D(n,e,t,i){return sd(!0),e[qt].createComment("")}var Kg=(()=>{class n{log(t){console.log(t)}warn(t){console.warn(t)}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"platform"})}return n})();var Jg=new Fe("");var Gd=new Fe("");function BE(){Rp(n=>{let e="";throw new Ne(-600,e)})}var xD=10;var $s=(()=>{class n{_runningTick=!1;_destroyed=!1;_destroyListeners=[];_views=[];internalErrorHandler=oe(Xi);afterRenderManager=oe(jS);zonelessEnabled=oe(Mc);rootEffectScheduler=oe(ud);dirtyFlags=0;tracingSnapshot=null;allTestViews=new Set;autoDetectTestViews=new Set;includeAllTestViews=!1;afterTick=new jt;get allViews(){return[...(this.includeAllTestViews?this.allTestViews:this.autoDetectTestViews).keys(),...this._views]}get destroyed(){return this._destroyed}componentTypes=[];components=[];internalPendingTask=oe(Yr);get isStable(){return this.internalPendingTask.hasPendingTasksObservable.pipe(kt(t=>!t))}constructor(){oe(js,{optional:!0})}whenStable(){let t;return new Promise(i=>{t=this.isStable.subscribe({next:r=>{r&&i()}})}).finally(()=>{t.unsubscribe()})}_injector=oe(pn);_rendererFactory=null;get injector(){return this._injector}bootstrap(t,i){return this.bootstrapImpl(t,i)}bootstrapImpl(t,i,r=ci.NULL){return this._injector.get($t).run(()=>{if(bt(mt.BootstrapComponentStart),!this._injector.get(Zg).done){let m="";throw new Ne(405,m)}let a=zo(t),c=this._injector.get(Hs),l=new Nc(a,c);this.componentTypes.push(t);let{hostElement:u,directives:d,bindings:f}=SD(i),h=u||l.selector,g=l.create(r,[],h,c.injector,d,f),_=g.location.nativeElement,p=g.injector.get(Jg,null);return p?.registerApplication(_),g.onDestroy(()=>{this.detachView(g.hostView),wc(this.components,g),p?.unregisterApplication(_)}),this._loadComponent(g),bt(mt.BootstrapComponentEnd,g),g})}tick(){this.zonelessEnabled||(this.dirtyFlags|=1),this._tick()}_tick(){bt(mt.ChangeDetectionStart),this.tracingSnapshot!==null?this.tracingSnapshot.run(Fg.CHANGE_DETECTION,this.tickImpl):this.tickImpl()}tickImpl=()=>{if(this._runningTick)throw bt(mt.ChangeDetectionEnd),new Ne(101,!1);let t=Re(null);try{this._runningTick=!0,this.synchronize()}finally{this._runningTick=!1,this.tracingSnapshot?.dispose(),this.tracingSnapshot=null,Re(t),this.afterTick.next(),bt(mt.ChangeDetectionEnd)}};synchronize(){this._rendererFactory===null&&!this._injector.destroyed&&(this._rendererFactory=this._injector.get(Zo,null,{optional:!0}));let t=0;for(;this.dirtyFlags!==0&&t++<xD;){bt(mt.ChangeDetectionSyncStart);try{this.synchronizeOnce()}finally{bt(mt.ChangeDetectionSyncEnd)}}}synchronizeOnce(){this.dirtyFlags&16&&(this.dirtyFlags&=-17,this.rootEffectScheduler.flush());let t=!1;if(this.dirtyFlags&7){let i=!!(this.dirtyFlags&1);this.dirtyFlags&=-8,this.dirtyFlags|=8;for(let{_lView:r}of this.allViews){if(!i&&!_c(r))continue;let o=i&&!this.zonelessEnabled?0:1;cE(r,o),t=!0}if(this.dirtyFlags&=-5,this.syncDirtyFlagsWithViews(),this.dirtyFlags&23)return}t||(this._rendererFactory?.begin?.(),this._rendererFactory?.end?.()),this.dirtyFlags&8&&(this.dirtyFlags&=-9,this.afterRenderManager.execute()),this.syncDirtyFlagsWithViews()}syncDirtyFlagsWithViews(){if(this.allViews.some(({_lView:t})=>_c(t))){this.dirtyFlags|=2;return}else this.dirtyFlags&=-8}attachView(t){let i=t;this._views.push(i),i.attachToAppRef(this)}detachView(t){let i=t;wc(this._views,i),i.detachFromAppRef()}_loadComponent(t){this.attachView(t.hostView);try{this.tick()}catch(r){this.internalErrorHandler(r)}this.components.push(t),this._injector.get(Gd,[]).forEach(r=>r(t))}ngOnDestroy(){if(!this._destroyed)try{this._destroyListeners.forEach(t=>t()),this._views.slice().forEach(t=>t.destroy())}finally{this._destroyed=!0,this._views=[],this._destroyListeners=[],this.tracingSnapshot?.dispose(),this.tracingSnapshot=null}}onDestroy(t){return this._destroyListeners.push(t),()=>wc(this._destroyListeners,t)}destroy(){if(this._destroyed)throw new Ne(406,!1);let t=this._injector;t.destroy&&!t.destroyed&&t.destroy()}get viewCount(){return this._views.length}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();function SD(n){return n===void 0||typeof n=="string"||n instanceof Element?{hostElement:n}:n}function wc(n,e){let t=n.indexOf(e);t>-1&&n.splice(t,1)}var vg=class{destroy(e){}updateValue(e,t){}swap(e,t){let i=Math.min(e,t),r=Math.max(e,t),o=this.detach(r);if(r-i>1){let s=this.detach(i);this.attach(i,o),this.attach(r,s)}else this.attach(i,o)}move(e,t){this.attach(t,this.detach(e))}};function Zm(n,e,t,i,r){return n===t&&Object.is(e,i)?1:Object.is(r(n,e),r(t,i))?-1:0}function ED(n,e,t,i){let r,o,s=0,a=n.length-1,c=void 0;if(Array.isArray(e)){Re(i);let l=e.length-1;for(Re(null);s<=a&&s<=l;){let u=n.at(s),d=e[s],f=Zm(s,u,s,d,t);if(f!==0){f<0&&n.updateValue(s,d),s++;continue}let h=n.at(a),g=e[l],_=Zm(a,h,l,g,t);if(_!==0){_<0&&n.updateValue(a,g),a--,l--;continue}let p=t(s,u),m=t(a,h),S=t(s,d);if(Object.is(S,m)){let I=t(l,g);Object.is(I,p)?(n.swap(s,a),n.updateValue(a,g),l--,a--):n.move(a,s),n.updateValue(s,d),s++;continue}if(r??=new Rd,o??=Qx(n,s,a,t),_g(n,r,s,S))n.updateValue(s,d),s++,a++;else if(o.has(S))r.set(p,n.detach(s)),a--;else{let I=n.create(s,e[s]);n.attach(s,I),s++,a++}}for(;s<=l;)Jx(n,r,t,s,e[s]),s++}else if(e!=null){Re(i);let l=e[Symbol.iterator],u=typeof l=="function"?l.call(e):null;if(Re(null),u===null)throw new Ne(-957,!1);let d=u.next();for(;!d.done&&s<=a;){let f=n.at(s),h=d.value,g=Zm(s,f,s,h,t);if(g!==0)g<0&&n.updateValue(s,h),s++,d=u.next();else{r??=new Rd,o??=Qx(n,s,a,t);let _=t(s,h);if(_g(n,r,s,_))n.updateValue(s,h),s++,a++,d=u.next();else if(!o.has(_))n.attach(s,n.create(s,h)),s++,a++,d=u.next();else{let p=t(s,f);r.set(p,n.detach(s)),a--}}}for(;!d.done;)Jx(n,r,t,n.length,d.value),d=u.next()}for(;s<=a;)n.destroy(n.detach(a--));r?.forEach(l=>{n.destroy(l)})}function _g(n,e,t,i){return e!==void 0&&e.has(i)?(n.attach(t,e.get(i)),e.delete(i),!0):!1}function Jx(n,e,t,i,r){if(_g(n,e,i,t(i,r)))n.updateValue(i,r);else{let o=n.create(i,r);n.attach(i,o)}}function Qx(n,e,t,i){let r=new Set;for(let o=e;o<=t;o++)r.add(i(o,n.at(o)));return r}var Rd=class{kvMap=new Map;_vMap=void 0;has(e){return this.kvMap.has(e)}delete(e){if(!this.has(e))return!1;let t=this.kvMap.get(e);return this._vMap!==void 0&&this._vMap.has(t)?(this.kvMap.set(e,this._vMap.get(t)),this._vMap.delete(t)):this.kvMap.delete(e),!0}get(e){return this.kvMap.get(e)}set(e,t){if(this.kvMap.has(e)){let i=this.kvMap.get(e);this._vMap===void 0&&(this._vMap=new Map);let r=this._vMap;for(;r.has(i);)i=r.get(i);r.set(i,t)}else this.kvMap.set(e,t)}forEach(e){for(let[t,i]of this.kvMap)if(e(i,t),this._vMap!==void 0){let r=this._vMap;for(;r.has(i);)i=r.get(i),e(i,t)}}};function Er(n,e,t,i,r,o,s,a){Zr("NgControlFlow");let c=vt(),l=Ii(),u=Yi(l.consts,o);return Ad(c,l,n,e,t,i,r,u,256,s,a),Qg}function Qg(n,e,t,i,r,o,s,a){return Zr("NgControlFlow"),MD(n,e,t,i,r,o,s,a),Qg}function MD(n,e,t,i,r,o,s,a){let c=vt(),l=Ii(),u=Yi(l.consts,o);Ad(c,l,n,e,t,i,r,u,512,s,a)}function Mr(n,e){Zr("NgControlFlow");let t=vt(),i=xc(),r=t[i]!==xr?t[i]:-1,o=r!==-1?Dd(t,gn+r):void 0,s=0;if(Lc(t,i,n)){let a=Re(null);try{if(o!==void 0&&mE(o,s),n!==-1){let c=gn+n,l=Dd(t,c),u=Mg(t[Be],c),d=yE(l,u,t),f=Bd(t,u,e,{dehydratedView:d});Hd(l,f,s,Ic(u,d))}}finally{Re(a)}}else if(o!==void 0){let a=pE(o,s);a!==void 0&&(a[Ht]=e)}}var xg=class{lContainer;$implicit;$index;constructor(e,t,i){this.lContainer=e,this.$implicit=t,this.$index=i}get $count(){return this.lContainer.length-Vt}};function jd(n){return n}var Sg=class{hasEmptyBlock;trackByFn;liveCollection;constructor(e,t,i){this.hasEmptyBlock=e,this.trackByFn=t,this.liveCollection=i}};function Wd(n,e,t,i,r,o,s,a,c,l,u,d,f){Zr("NgControlFlow");let h=vt(),g=Ii(),_=c!==void 0,p=vt(),m=a?s.bind(p[On][Ht]):s,S=new Sg(_,m);p[gn+n]=S,Ad(h,g,n+1,e,t,i,r,Yi(g.consts,o),256),_&&Ad(h,g,n+2,c,l,u,d,Yi(g.consts,f),512)}var Eg=class extends vg{lContainer;hostLView;templateTNode;operationsCounter=void 0;needsIndexUpdate=!1;constructor(e,t,i){super(),this.lContainer=e,this.hostLView=t,this.templateTNode=i}get length(){return this.lContainer.length-Vt}at(e){return this.getLView(e)[Ht].$implicit}attach(e,t){let i=t[jo];this.needsIndexUpdate||=e!==this.length,Hd(this.lContainer,t,e,Ic(this.templateTNode,i)),bD(this.lContainer,e)}detach(e){return this.needsIndexUpdate||=e!==this.length-1,wD(this.lContainer,e),TD(this.lContainer,e)}create(e,t){let i=lg(this.lContainer,this.templateTNode.tView.ssrId);return Bd(this.hostLView,this.templateTNode,new xg(this.lContainer,t,e),{dehydratedView:i})}destroy(e){Fd(e[Be],e)}updateValue(e,t){this.getLView(e)[Ht].$implicit=t}reset(){this.needsIndexUpdate=!1}updateIndexes(){if(this.needsIndexUpdate)for(let e=0;e<this.length;e++)this.getLView(e)[Ht].$index=e}getLView(e){return CD(this.lContainer,e)}};function $d(n){let e=Re(null),t=$r();try{let i=vt(),r=i[Be],o=i[t],s=t+1,a=Dd(i,s);if(o.liveCollection===void 0){let l=Mg(r,s);o.liveCollection=new Eg(a,i,l)}else o.liveCollection.reset();let c=o.liveCollection;if(ED(c,n,o.trackByFn,e),c.updateIndexes(),o.hasEmptyBlock){let l=xc(),u=c.length===0;if(Lc(i,l,u)){let d=t+2,f=Dd(i,d);if(u){let h=Mg(r,d),g=yE(f,h,i),_=Bd(i,h,void 0,{dehydratedView:g});Hd(f,_,0,Ic(h,g))}else r.firstUpdatePass&&yR(f),mE(f,0)}}}finally{Re(e)}}function Dd(n,e){return n[e]}function bD(n,e){if(n.length<=Vt)return;let t=Vt+e,i=n[t];i&&MA(i)}function wD(n,e){if(n.length<=Vt)return;let t=Vt+e,i=n[t];i&&EA(i)}function TD(n,e){return Rc(n,e)}function CD(n,e){return pE(n,e)}function Mg(n,e){return Xu(n,e)}function eS(n,e,t,i,r){nE(e,n,t,r?"class":"style",i)}function Nd(n,e,t,i){let r=vt(),o=r[Be],s=n+gn,a=o.firstCreatePass?ME(s,r,2,e,YA,nx(),t,i):o.data[s];if(Wr(a)){let c=r[Ti].tracingService;if(c&&c.componentCreate){let l=o.data[a.directiveStart+a.componentOffset];return c.componentCreate(xE(l),()=>(tS(n,e,r,a,i),Nd))}}return tS(n,e,r,a,i),Nd}function tS(n,e,t,i,r){if(eE(i,t,n,e,HE),$u(i)){let o=t[Be];VA(o,t,i),OS(o,i,t)}r!=null&&Gg(t,i)}function ey(){let n=Ii(),e=fi(),t=tE(e);return n.firstCreatePass&&bE(n,t),Pm(t)&&Om(),Nm(),t.classesWithoutHost!=null&&II(t)&&eS(n,t,vt(),t.classesWithoutHost,!0),t.stylesWithoutHost!=null&&AI(t)&&eS(n,t,vt(),t.stylesWithoutHost,!1),ey}function qs(n,e,t,i){return Nd(n,e,t,i),ey(),qs}function Kt(n,e,t,i){let r=vt(),o=r[Be],s=n+gn,a=o.firstCreatePass?FR(s,o,2,e,t,i):o.data[s];return eE(a,r,n,e,HE),i!=null&&Gg(r,a),Kt}function vn(){let n=fi(),e=tE(n);return Pm(e)&&Om(),Nm(),vn}function Di(n,e,t,i){return Kt(n,e,t,i),vn(),Di}var HE=(n,e,t,i,r)=>(sd(!0),US(e[qt],i,Hm()));function ty(){return vt()}function Ki(n,e,t){let i=vt(),r=xc();if(Lc(i,r,e)){let o=Ii(),s=yx();WA(s,i,n,e,i[qt],t)}return Ki}function Ys(n,e,t){let i=vt(),r=Ii(),o=fi();return(o.type&3||t)&&ER(o,r,i,t,i[qt],n,e,SR(o,i,e)),Ys}function hi(n=1){return gx(n)}function qd(n,e,t,i){return uD(n,sD(e,t,i)),qd}function ny(n=1){nd(fx()+n)}function fd(n,e){return n<<17|e<<2}function Ko(n){return n>>17&32767}function ID(n){return(n&2)==2}function AD(n,e){return n&131071|e<<17}function bg(n){return n|2}function Vs(n){return(n&131068)>>2}function Km(n,e){return n&-131069|e<<2}function RD(n){return(n&1)===1}function wg(n){return n|1}function DD(n,e,t,i,r,o){let s=o?e.classBindings:e.styleBindings,a=Ko(s),c=Vs(s);n[i]=t;let l=!1,u;if(Array.isArray(t)){let d=t;u=d[1],(u===null||As(d,u)>0)&&(l=!0)}else u=t;if(r)if(c!==0){let f=Ko(n[a+1]);n[i+1]=fd(f,a),f!==0&&(n[f+1]=Km(n[f+1],i)),n[a+1]=AD(n[a+1],i)}else n[i+1]=fd(a,0),a!==0&&(n[a+1]=Km(n[a+1],i)),a=i;else n[i+1]=fd(c,0),a===0?a=i:n[c+1]=Km(n[c+1],i),c=i;l&&(n[i+1]=bg(n[i+1])),nS(n,u,i,!0),nS(n,u,i,!1),ND(e,u,n,i,o),s=fd(a,c),o?e.classBindings=s:e.styleBindings=s}function ND(n,e,t,i,r){let o=r?n.residualClasses:n.residualStyles;o!=null&&typeof e=="string"&&As(o,e)>=0&&(t[i+1]=wg(t[i+1]))}function nS(n,e,t,i){let r=n[t+1],o=e===null,s=i?Ko(r):Vs(r),a=!1;for(;s!==0&&(a===!1||o);){let c=n[s],l=n[s+1];PD(c,e)&&(a=!0,n[s+1]=i?wg(l):bg(l)),s=i?Ko(l):Vs(l)}a&&(n[t+1]=i?bg(r):wg(r))}function PD(n,e){return n===null||e==null||(Array.isArray(n)?n[1]:n)===e?!0:Array.isArray(n)&&typeof e=="string"?As(n,e)>=0:!1}function Xs(n,e){return OD(n,e,null,!0),Xs}function OD(n,e,t,i){let r=vt(),o=Ii(),s=ax(2);if(o.firstUpdatePass&&FD(o,n,s,i),e!==xr&&Lc(r,s,e)){let a=o.data[$r()];VD(o,a,r,r[qt],n,r[s+1]=zD(e,t),i,s)}}function LD(n,e){return e>=n.expandoStartIndex}function FD(n,e,t,i){let r=n.data;if(r[t+1]===null){let o=r[$r()],s=LD(n,t);GD(o,i)&&e===null&&!s&&(e=!1),e=kD(r,o,e,i),DD(r,o,e,t,s,i)}}function kD(n,e,t,i){let r=dx(n),o=i?e.residualClasses:e.residualStyles;if(r===null)(i?e.classBindings:e.styleBindings)===0&&(t=Jm(null,n,e,t,i),t=Oc(t,e.attrs,i),o=null);else{let s=e.directiveStylingLast;if(s===-1||n[s]!==r)if(t=Jm(r,n,e,t,i),o===null){let c=UD(n,e,i);c!==void 0&&Array.isArray(c)&&(c=Jm(null,n,e,c[1],i),c=Oc(c,e.attrs,i),BD(n,e,i,c))}else o=HD(n,e,i)}return o!==void 0&&(i?e.residualClasses=o:e.residualStyles=o),t}function UD(n,e,t){let i=t?e.classBindings:e.styleBindings;if(Vs(i)!==0)return n[Ko(i)]}function BD(n,e,t,i){let r=t?e.classBindings:e.styleBindings;n[Ko(r)]=i}function HD(n,e,t){let i,r=e.directiveEnd;for(let o=1+e.directiveStylingLast;o<r;o++){let s=n[o].hostAttrs;i=Oc(i,s,t)}return Oc(i,e.attrs,t)}function Jm(n,e,t,i,r){let o=null,s=t.directiveEnd,a=t.directiveStylingLast;for(a===-1?a=t.directiveStart:a++;a<s&&(o=e[a],i=Oc(i,o.hostAttrs,r),o!==n);)a++;return n!==null&&(t.directiveStylingLast=a),i}function Oc(n,e,t){let i=t?1:2,r=-1;if(e!==null)for(let o=0;o<e.length;o++){let s=e[o];typeof s=="number"?r=s:r===i&&(Array.isArray(n)||(n=n===void 0?[]:["",n]),V_(n,s,t?!0:e[++o]))}return n===void 0?null:n}function VD(n,e,t,i,r,o,s,a){if(!(e.type&3))return;let c=n.data,l=c[a+1],u=RD(l)?iS(c,e,t,r,Vs(l),s):void 0;if(!Pd(u)){Pd(o)||ID(l)&&(o=iS(c,null,t,r,a,s));let d=Cm($r(),t);kA(i,s,d,r,o)}}function iS(n,e,t,i,r,o){let s=e===null,a;for(;r>0;){let c=n[r],l=Array.isArray(c),u=l?c[1]:c,d=u===null,f=t[r+1];f===xr&&(f=d?hr:void 0);let h=d?Gu(f,i):u===i?f:void 0;if(l&&!Pd(h)&&(h=Gu(c,i)),Pd(h)&&(a=h,s))return a;let g=n[r+1];r=s?Ko(g):Vs(g)}if(e!==null){let c=o?e.residualClasses:e.residualStyles;c!=null&&(a=Gu(c,i))}return a}function Pd(n){return n!==void 0}function zD(n,e){return n==null||n===""||(typeof e=="string"?n=Cc(n)+e:typeof n=="object"&&(n=dc(Cc(n)))),n}function GD(n,e){return(n.flags&(e?8:16))!==0}function jn(n,e=""){let t=vt(),i=Ii(),r=n+gn,o=i.firstCreatePass?Vd(i,r,1,e,null):i.data[r],s=jD(i,t,o,e);t[r]=s,od()&&Ug(i,t,s,o),Ls(o,!1)}var jD=(n,e,t,i)=>(sd(!0),nA(e[qt],i));function WD(n,e,t,i=""){return Lc(n,xc(),t)?e+pm(t)+i:xr}function Ni(n){return Uc("",n),Ni}function Uc(n,e,t){let i=vt(),r=WD(i,n,e,t);return r!==xr&&$D(i,$r(),r),Uc}function $D(n,e,t){let i=Cm(e,n);iA(n[qt],i,t)}var VE=(()=>{class n{applicationErrorHandler=oe(Xi);appRef=oe($s);taskService=oe(Yr);ngZone=oe($t);zonelessEnabled=oe(Mc);tracing=oe(js,{optional:!0});zoneIsDefined=typeof Zone<"u"&&!!Zone.root.run;schedulerTickApplyArgs=[{data:{__scheduler_tick__:!0}}];subscriptions=new dn;innerNgZone=this.zoneIsDefined?this.ngZone._inner??null:null;scheduleInRootZone=!this.zonelessEnabled&&this.zoneIsDefined&&(oe(Wm,{optional:!0})??!1);cancelScheduledCallback=null;useMicrotaskScheduler=!1;runningTick=!1;pendingRenderTaskId=null;constructor(){this.subscriptions.add(this.appRef.afterTick.subscribe(()=>{let t=this.taskService.add();if(!this.runningTick&&(this.cleanup(),!this.zonelessEnabled||this.appRef.includeAllTestViews)){this.taskService.remove(t);return}this.switchToMicrotaskScheduler(),this.taskService.remove(t)})),this.subscriptions.add(this.ngZone.onUnstable.subscribe(()=>{this.runningTick||this.cleanup()}))}switchToMicrotaskScheduler(){this.ngZone.runOutsideAngular(()=>{let t=this.taskService.add();this.useMicrotaskScheduler=!0,queueMicrotask(()=>{this.useMicrotaskScheduler=!1,this.taskService.remove(t)})})}notify(t){if(!this.zonelessEnabled&&t===5)return;switch(t){case 0:case 2:{this.appRef.dirtyFlags|=2;break}case 3:case 4:case 5:case 1:{this.appRef.dirtyFlags|=4;break}case 6:{this.appRef.dirtyFlags|=2;break}case 12:{this.appRef.dirtyFlags|=16;break}case 13:{this.appRef.dirtyFlags|=2;break}case 11:break;default:this.appRef.dirtyFlags|=8}if(this.appRef.dirtyFlags!==0&&!this.appRef.destroyed&&(this.appRef.tracingSnapshot=this.tracing?.snapshot(this.appRef.tracingSnapshot)??null),!this.shouldScheduleTick())return;let i=this.useMicrotaskScheduler?Sx:zm;this.pendingRenderTaskId=this.taskService.add(),this.scheduleInRootZone?this.cancelScheduledCallback=Zone.root.run(()=>i(()=>this.tick())):this.cancelScheduledCallback=this.ngZone.runOutsideAngular(()=>i(()=>this.tick()))}shouldScheduleTick(){return!(this.appRef.destroyed||this.pendingRenderTaskId!==null||this.runningTick||this.appRef._runningTick||!this.zonelessEnabled&&this.innerNgZone!==null&&this.isInNgZone())}isInNgZone(){let t=Zone.current;for(;t;){if(t===this.innerNgZone)return!0;t=t.parent}return!1}tick(){if(this.runningTick||this.appRef.destroyed)return;if(this.appRef.dirtyFlags===0){this.appRef.tracingSnapshot?.dispose(),this.appRef.tracingSnapshot=null,this.cleanup();return}!this.zonelessEnabled&&this.appRef.dirtyFlags&7&&(this.appRef.dirtyFlags|=1);let t=this.taskService.add();try{this.ngZone.run(()=>{this.runningTick=!0,this.appRef._tick()},void 0,this.schedulerTickApplyArgs)}catch(i){this.applicationErrorHandler(i)}finally{this.taskService.remove(t),this.cleanup()}}ngOnDestroy(){this.subscriptions.unsubscribe(),this.cleanup()}cleanup(){if(this.runningTick=!1,this.cancelScheduledCallback?.(),this.cancelScheduledCallback=null,this.pendingRenderTaskId!==null){let t=this.pendingRenderTaskId;this.pendingRenderTaskId=null,this.taskService.remove(t)}}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();function iy(){return Zr("NgZoneless"),Vr([...ry(),[]])}function ry(){return[{provide:Ho,useExisting:VE},{provide:$t,useClass:lc},{provide:Mc,useValue:!0}]}var oy=(()=>{class n{compileModuleSync(t){return new Id(t)}compileModuleAsync(t){return Promise.resolve(this.compileModuleSync(t))}clearCache(){}clearCacheFor(t){}getModuleId(t){}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();function Bc(n,e){return tc(n,e?.equal)}function Kr(n){return K0(n)}function WE(n,e){let t=Object.create(cS);t.value=n,t.transformFn=e?.transform;function i(){if(Ao(t),t.value===Tg){let r=null;throw new Ne(-950,r)}return t.value}return i[Mn]=t,i}function cy(n){return u1(n)?n.default:n}function u1(n){return n&&typeof n=="object"&&"default"in n}function zE(n,e){return WE(n,e)}function d1(n){return WE(Tg,n)}var ly=(zE.required=d1,zE);function GE(n,e){return PE(e)}function f1(n,e){return OE(e)}var $E=(GE.required=f1,GE);var h1=1e4;var Y9=h1-1e3;var uy=(()=>{class n{static __NG_ELEMENT_ID__=p1}return n})();function p1(n){return m1(fi(),vt(),(n&16)===16)}function m1(n,e,t){if(Wr(n)&&!t){let i=qi(n.index,e);return new Xr(i,i)}else if(n.type&175){let i=e[On];return new Xr(i,e)}return null}var sy=new Fe(""),g1=new Fe("");function Yd(n){return!n.moduleRef}function y1(n){let e=Yd(n)?n.r3Injector:n.moduleRef.injector,t=e.get($t);return t.run(()=>{Yd(n)?n.r3Injector.resolveInjectorInitializers():n.moduleRef.resolveInjectorInitializers();let i=e.get(Xi),r;if(t.runOutsideAngular(()=>{r=t.onError.subscribe({next:i})}),Yd(n)){let s=()=>e.destroy(),a=n.platformInjector.get(sy);a.add(s),e.onDestroy(()=>{r.unsubscribe(),a.delete(s)})}else{let s=()=>n.moduleRef.destroy(),a=n.platformInjector.get(sy);a.add(s),n.moduleRef.onDestroy(()=>{wc(n.allPlatformModules,n.moduleRef),r.unsubscribe(),a.delete(s)})}let o=(s,a)=>{if(!e.destroyed){if(!e.get(g1,!0)){a?.();return}s()}};return _1(i,t,e,()=>{let s=e.get(Yr),a=s.add(),c=e.get(Zg);if(Yd(n)){let l=e.get($s);return c.runInitializers(),c.donePromise.then(()=>(o(()=>{n.rootComponent!==void 0&&l.bootstrap(n.rootComponent)}),l)).finally(()=>{s.remove(a)})}return c.runInitializers(),c.donePromise.then(()=>(o(()=>v1?.(n.moduleRef,n.allPlatformModules),()=>n.allPlatformModules.push(n.moduleRef)),n.moduleRef)).finally(()=>{s.remove(a)})})})}var v1;function _1(n,e,t,i){try{let r=i();return Fc(r)?r.catch(o=>{throw t.destroyed||e.runOutsideAngular(()=>n(o)),o}):r}catch(r){throw t.destroyed||e.runOutsideAngular(()=>n(r)),r}}var Xd=null;function x1(n=[],e){return ci.create({name:e,providers:[{provide:pc,useValue:"platform"},{provide:sy,useValue:new Set([()=>Xd=null])},...n]})}function S1(n=[]){if(Xd)return Xd;let e=x1(n);return Xd=e,BE(),E1(e),e}function E1(n){let e=n.get(ad,null);mn(n,()=>{e?.forEach(t=>t())})}function qE(n){let{rootComponent:e,appProviders:t,platformProviders:i,platformRef:r}=n;bt(mt.BootstrapApplicationStart);try{let o=r?.injector??S1(i),s=[ry(),wx,...t||[]],a=new Pc({providers:s,parent:o,debugName:"",runEnvironmentInitializers:!1});if(r?.destroyed){let c=a.injector.get($s);return a.injector.destroy(),Promise.resolve(c)}return y1({r3Injector:a.injector,platformInjector:o,rootComponent:e})}catch(o){return Promise.reject(o)}finally{bt(mt.BootstrapApplicationEnd)}}var YE=null;function br(){return YE}function dy(n){YE??=n}var Hc=class{},Zd=(()=>{class n{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:()=>oe(XE),providedIn:"platform"})}return n})();var XE=(()=>{class n extends Zd{_location;_history;_doc=oe(Yt);constructor(){super(),this._location=window.location,this._history=window.history}getBaseHrefFromDOM(){return br().getBaseHref(this._doc)}onPopState(t){let i=br().getGlobalEventTarget(this._doc,"window");return i.addEventListener("popstate",t,!1),()=>i.removeEventListener("popstate",t)}onHashChange(t){let i=br().getGlobalEventTarget(this._doc,"window");return i.addEventListener("hashchange",t,!1),()=>i.removeEventListener("hashchange",t)}get href(){return this._location.href}get protocol(){return this._location.protocol}get hostname(){return this._location.hostname}get port(){return this._location.port}get pathname(){return this._location.pathname}get search(){return this._location.search}get hash(){return this._location.hash}set pathname(t){this._location.pathname=t}pushState(t,i,r){this._history.pushState(t,i,r)}replaceState(t,i,r){(r===""?this.href:new URL(r,this._doc.baseURI).href)===this.href?this._history.replaceState(t,i):this._history.replaceState(t,i,r)}forward(){this._history.forward()}back(){this._history.back()}historyGo(t=0){this._history.go(t)}getState(){return this._history.state}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:()=>new n,providedIn:"platform"})}return n})();function JE(n,e){return n?e?n.endsWith("/")?e.startsWith("/")?n+e.slice(1):n+e:e.startsWith("/")?n+e:`${n}/${e}`:n:e}function ZE(n){let e=n.search(/#|\?|$/);return n[e-1]==="/"?n.slice(0,e-1)+n.slice(e):n}function Jr(n){return n&&n[0]!=="?"?`?${n}`:n}var Kd=(()=>{class n{historyGo(t){throw new Error("")}static \u0275fac=function(i){return new(i||n)};static \u0275prov=ct({token:n,factory:()=>oe(b1),providedIn:"root"})}return n})(),M1=new Fe(""),b1=(()=>{class n extends Kd{_platformLocation;_baseHref;_removeListenerFns=[];constructor(t,i){super(),this._platformLocation=t,this._baseHref=i??this._platformLocation.getBaseHrefFromDOM()??oe(Yt).location?.origin??""}ngOnDestroy(){for(;this._removeListenerFns.length;)this._removeListenerFns.pop()()}onPopState(t){this._removeListenerFns.push(this._platformLocation.onPopState(t),this._platformLocation.onHashChange(t))}getBaseHref(){return this._baseHref}prepareExternalUrl(t){return JE(this._baseHref,t)}path(t=!1){let i=this._platformLocation.pathname+Jr(this._platformLocation.search),r=this._platformLocation.hash;return r&&t?`${i}${r}`:i}pushState(t,i,r,o){let s=this.prepareExternalUrl(r+Jr(o));this._platformLocation.pushState(t,i,s)}replaceState(t,i,r,o){let s=this.prepareExternalUrl(r+Jr(o));this._platformLocation.replaceState(t,i,s)}forward(){this._platformLocation.forward()}back(){this._platformLocation.back()}getState(){return this._platformLocation.getState()}historyGo(t=0){this._platformLocation.historyGo?.(t)}static \u0275fac=function(i){return new(i||n)(Ke(Zd),Ke(M1,8))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();var Ks=(()=>{class n{_subject=new jt;_basePath;_locationStrategy;_urlChangeListeners=[];_urlChangeSubscription=null;constructor(t){this._locationStrategy=t;let i=this._locationStrategy.getBaseHref();this._basePath=C1(ZE(KE(i))),this._locationStrategy.onPopState(r=>{let o={url:this.path(!0),pop:!0,state:r.state,type:r.type};r.hasUAVisualTransition&&(o.hasUAVisualTransition=!0),this._subject.next(o)})}ngOnDestroy(){this._urlChangeSubscription?.unsubscribe(),this._urlChangeListeners=[]}path(t=!1){return this.normalize(this._locationStrategy.path(t))}getState(){return this._locationStrategy.getState()}isCurrentPathEqualTo(t,i=""){return this.path()==this.normalize(t+Jr(i))}normalize(t){return n.stripTrailingSlash(T1(this._basePath,KE(t)))}prepareExternalUrl(t){return t&&t[0]!=="/"&&(t="/"+t),this._locationStrategy.prepareExternalUrl(t)}go(t,i="",r=null){this._locationStrategy.pushState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+Jr(i)),r)}replaceState(t,i="",r=null){this._locationStrategy.replaceState(r,"",t,i),this._notifyUrlChangeListeners(this.prepareExternalUrl(t+Jr(i)),r)}forward(){this._locationStrategy.forward()}back(){this._locationStrategy.back()}historyGo(t=0){this._locationStrategy.historyGo?.(t)}onUrlChange(t){return this._urlChangeListeners.push(t),this._urlChangeSubscription??=this.subscribe(i=>{this._notifyUrlChangeListeners(i.url,i.state)}),()=>{let i=this._urlChangeListeners.indexOf(t);i>-1&&this._urlChangeListeners.splice(i,1),this._urlChangeListeners.length===0&&(this._urlChangeSubscription?.unsubscribe(),this._urlChangeSubscription=null)}}_notifyUrlChangeListeners(t="",i){this._urlChangeListeners.forEach(r=>r(t,i))}subscribe(t,i,r){return this._subject.subscribe({next:t,error:i??void 0,complete:r??void 0})}static normalizeQueryParams=Jr;static joinWithSlash=JE;static stripTrailingSlash=ZE;static \u0275fac=function(i){return new(i||n)(Ke(Kd))};static \u0275prov=ct({token:n,factory:()=>w1(),providedIn:"root"})}return n})();function w1(){return new Ks(Ke(Kd))}function T1(n,e){if(!n||!e.startsWith(n))return e;let t=e.substring(n.length);return t===""||["/",";","?","#"].includes(t[0])?t:e}function KE(n){return n.replace(/\/index\.html$/,"")}function C1(n){if(new RegExp("^(https?:)?//").test(n)){let[,t]=n.split(/\/\/[^\/]+/);return t}return n}function fy(n,e){e=encodeURIComponent(e);for(let t of n.split(";")){let i=t.indexOf("="),[r,o]=i==-1?[t,""]:[t.slice(0,i),t.slice(i+1)];if(r.trim()!==e)continue;let s=o;try{s=decodeURIComponent(o)}catch{}return s.length>1&&s[0]==='"'&&s[s.length-1]==='"'&&(s=s.slice(1,-1)),s}return null}var QE="browser";var Vc=class{_doc;constructor(e){this._doc=e}manager},Jd=(()=>{class n extends Vc{constructor(t){super(t)}supports(t){return!0}addEventListener(t,i,r,o){return t.addEventListener(i,r,o),()=>this.removeEventListener(t,i,r,o)}removeEventListener(t,i,r,o){return t.removeEventListener(i,r,o)}static \u0275fac=function(i){return new(i||n)(Ke(Yt))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),tf=new Fe(""),gy=(()=>{class n{_zone;_plugins;_eventNameToPlugin=new Map;constructor(t,i){this._zone=i,t.forEach(s=>{s.manager=this});let r=t.filter(s=>!(s instanceof Jd));this._plugins=r.slice().reverse();let o=t.find(s=>s instanceof Jd);o&&this._plugins.push(o)}addEventListener(t,i,r,o){return this._findPluginFor(i).addEventListener(t,i,r,o)}getZone(){return this._zone}_findPluginFor(t){let i=this._eventNameToPlugin.get(t);if(i)return i;if(i=this._plugins.find(o=>o.supports(t)),!i)throw new Ne(-5101,!1);return this._eventNameToPlugin.set(t,i),i}static \u0275fac=function(i){return new(i||n)(Ke(tf),Ke($t))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),hy="ng-app-id";function eM(n){for(let e of n)e.remove()}function tM(n,e){let t=e.createElement("style");return t.textContent=n,t}function I1(n,e,t,i){let r=n.head?.querySelectorAll(`style[${hy}="${e}"],link[${hy}="${e}"]`);if(!r||r.length===0)return!1;for(let o of r)o.removeAttribute(hy),o instanceof HTMLLinkElement?i.set(o.href.slice(o.href.lastIndexOf("/")+1),{usage:0,elements:[o]}):o.textContent&&t.set(o.textContent,{usage:0,elements:[o]});return!0}function my(n,e){let t=e.createElement("link");return t.setAttribute("rel","stylesheet"),t.setAttribute("href",n),t}var yy=(()=>{class n{doc;appId;nonce;inline=new Map;external=new Map;hosts=new Set;constructor(t,i,r,o={}){this.doc=t,this.appId=i,this.nonce=r,I1(t,i,this.inline,this.external)&&this.hosts.add(t.head)}addStyles(t,i){for(let r of t)this.addUsage(r,this.inline,tM);i?.forEach(r=>this.addUsage(r,this.external,my))}removeStyles(t,i){for(let r of t)this.removeUsage(r,this.inline);i?.forEach(r=>this.removeUsage(r,this.external))}addUsage(t,i,r){let o=i.get(t);o?o.usage++:i.set(t,{usage:1,elements:[...this.hosts].map(s=>this.addElement(s,r(t,this.doc)))})}removeUsage(t,i){let r=i.get(t);r&&(r.usage--,r.usage<=0&&(eM(r.elements),i.delete(t)))}ngOnDestroy(){for(let[,{elements:t}]of[...this.inline,...this.external])eM(t);this.hosts.clear()}addHost(t){if(!this.hosts.has(t)){this.hosts.add(t);for(let[i,{elements:r}]of this.inline)r.push(this.addElement(t,tM(i,this.doc)));for(let[i,{elements:r}]of this.external)r.push(this.addElement(t,my(i,this.doc)))}}removeHost(t){this.hosts.delete(t);for(let i of[...this.inline.values(),...this.external.values()]){let r=[];for(let o of i.elements)o.parentNode===t?o.remove():r.push(o);i.elements=r}}addElement(t,i){return this.nonce&&i.setAttribute("nonce",this.nonce),t.appendChild(i)}static \u0275fac=function(i){return new(i||n)(Ke(Yt),Ke(Sc),Ke(cd,8),Ke(Ec))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),py={svg:"http://www.w3.org/2000/svg",xhtml:"http://www.w3.org/1999/xhtml",xlink:"http://www.w3.org/1999/xlink",xml:"http://www.w3.org/XML/1998/namespace",xmlns:"http://www.w3.org/2000/xmlns/",math:"http://www.w3.org/1998/Math/MathML"},vy=/%COMP%/g;var iM="%COMP%",A1=`_nghost-${iM}`,R1=`_ngcontent-${iM}`,D1=!0,N1=new Fe("",{factory:()=>D1}),P1=new Fe("");function O1(n){return R1.replace(vy,n)}function L1(n){return A1.replace(vy,n)}function rM(n,e){return e.map(t=>t.replace(vy,n))}var _y=(()=>{class n{eventManager;sharedStylesHost;appId;removeStylesOnCompDestroy;doc;ngZone;nonce;tracingService;rendererByCompId=new Map;defaultRenderer;cssVarNamespace;constructor(t,i,r,o,s,a,c=null,l=null,u=null){this.eventManager=t,this.sharedStylesHost=i,this.appId=r,this.removeStylesOnCompDestroy=o,this.doc=s,this.ngZone=a,this.nonce=c,this.tracingService=l,this.cssVarNamespace=u??"",this.defaultRenderer=new zc(t,s,a,this.tracingService,this.cssVarNamespace)}createRenderer(t,i){if(!t||!i)return this.defaultRenderer;let r=this.getOrCreateRenderer(t,i);return r instanceof ef?r.applyToHost(t):r instanceof Gc&&r.applyStyles(),r}getOrCreateRenderer(t,i){let r=this.rendererByCompId,o=r.get(i.id);if(!o){let s=this.doc,a=this.ngZone,c=this.eventManager,l=this.sharedStylesHost,u=this.removeStylesOnCompDestroy,d=this.tracingService;switch(i.encapsulation){case Ri.Emulated:o=new ef(c,l,i,this.appId,u,s,a,d,this.cssVarNamespace);break;case Ri.ShadowDom:return new Qd(c,t,i,s,a,this.nonce,d,this.cssVarNamespace,l);case Ri.ExperimentalIsolatedShadowDom:return new Qd(c,t,i,s,a,this.nonce,d,this.cssVarNamespace);default:o=new Gc(c,l,i,u,s,a,d,this.cssVarNamespace);break}r.set(i.id,o)}return o}ngOnDestroy(){this.rendererByCompId.clear()}componentReplaced(t){this.rendererByCompId.delete(t)}static \u0275fac=function(i){return new(i||n)(Ke(gy),Ke(Jo),Ke(Sc),Ke(N1),Ke(Yt),Ke($t),Ke(cd),Ke(js,8),Ke(P1,8))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})(),zc=class{eventManager;doc;ngZone;tracingService;cssVarNamespace;data=Object.create(null);throwOnSyntheticProps=!0;constructor(e,t,i,r,o=""){this.eventManager=e,this.doc=t,this.ngZone=i,this.tracingService=r,this.cssVarNamespace=o}destroy(){}destroyNode=null;createElement(e,t){return t?this.doc.createElementNS(py[t]||t,e):this.doc.createElement(e)}createComment(e){return this.doc.createComment(e)}createText(e){return this.doc.createTextNode(e)}appendChild(e,t){(nM(e)?e.content:e).appendChild(t)}insertBefore(e,t,i){if(e){let r=nM(e)?e.content:e;try{r.insertBefore(t,i)}catch(o){throw i!=null&&i.parentNode!==r?new Ne(-5106,!1):o}}}removeChild(e,t){t.remove()}selectRootElement(e,t){let i=typeof e=="string"?this.doc.querySelector(e):e;if(!i)throw new Ne(-5104,!1);return t||(i.textContent=""),i}parentNode(e){return e.parentNode}nextSibling(e){return e.nextSibling}setAttribute(e,t,i,r){if(r){t=r+":"+t;let o=py[r];o?e.setAttributeNS(o,t,i):e.setAttribute(t,i)}else e.setAttribute(t,i)}removeAttribute(e,t,i){if(i){let r=py[i];r?e.removeAttributeNS(r,t):e.removeAttribute(`${i}:${t}`)}else e.removeAttribute(t)}addClass(e,t){e.classList.add(t)}removeClass(e,t){e.classList.remove(t)}setStyle(e,t,i,r){let o=t.startsWith("--");o&&(t=t.replace("%NS%",this.cssVarNamespace)),o||r&(_r.DashCase|_r.Important)?e.style.setProperty(t,i,r&_r.Important?"important":""):e.style[t]=i}removeStyle(e,t,i){let r=t.startsWith("--");r&&(t=t.replace("%NS%",this.cssVarNamespace)),r||i&_r.DashCase?e.style.removeProperty(t):e.style[t]=""}setProperty(e,t,i){e!=null&&(e[t]=i)}setValue(e,t){e.nodeValue=t}listen(e,t,i,r){if(typeof e=="string"&&(e=br().getGlobalEventTarget(this.doc,e),!e))throw new Ne(-5102,!1);let o=this.decoratePreventDefault(i);return this.tracingService?.wrapEventListener&&(o=this.tracingService.wrapEventListener(e,t,o)),this.eventManager.addEventListener(e,t,o,r)}decoratePreventDefault(e){return t=>{if(t==="__ngUnwrap__")return e;e(t)===!1&&t.preventDefault()}}};function nM(n){return n.tagName==="TEMPLATE"&&n.content!==void 0}var Qd=class extends zc{hostEl;sharedStylesHost;shadowRoot;constructor(e,t,i,r,o,s,a,c,l){super(e,r,o,a,c),this.hostEl=t,this.sharedStylesHost=l,this.shadowRoot=t.attachShadow({mode:"open"}),this.sharedStylesHost&&this.sharedStylesHost.addHost(this.shadowRoot);let u=i.styles;u=rM(i.id,u).map(f=>f.replace(/%NS%/g,c));for(let f of u){let h=document.createElement("style");s&&h.setAttribute("nonce",s),h.textContent=f,this.shadowRoot.appendChild(h)}let d=i.getExternalStyles?.();if(d)for(let f of d){let h=my(f,r);s&&h.setAttribute("nonce",s),this.shadowRoot.appendChild(h)}}nodeOrShadowRoot(e){return e===this.hostEl?this.shadowRoot:e}appendChild(e,t){return super.appendChild(this.nodeOrShadowRoot(e),t)}insertBefore(e,t,i){return super.insertBefore(this.nodeOrShadowRoot(e),t,i)}removeChild(e,t){return super.removeChild(null,t)}parentNode(e){return this.nodeOrShadowRoot(super.parentNode(this.nodeOrShadowRoot(e)))}destroy(){this.sharedStylesHost&&this.sharedStylesHost.removeHost(this.shadowRoot)}},Gc=class extends zc{sharedStylesHost;removeStylesOnCompDestroy;styles;styleUrls;constructor(e,t,i,r,o,s,a,c,l){super(e,o,s,a,c),this.sharedStylesHost=t,this.removeStylesOnCompDestroy=r;let u=i.styles,d=l?rM(l,u):u;this.styles=d.map(f=>f.replace(/%NS%/g,c)),this.styleUrls=i.getExternalStyles?.(l)}applyStyles(){this.sharedStylesHost.addStyles(this.styles,this.styleUrls)}destroy(){this.removeStylesOnCompDestroy&&Lg.size===0&&this.sharedStylesHost.removeStyles(this.styles,this.styleUrls)}},ef=class extends Gc{contentAttr;hostAttr;constructor(e,t,i,r,o,s,a,c,l){let u=r+"-"+i.id;super(e,t,i,o,s,a,c,l,u),this.contentAttr=O1(u),this.hostAttr=L1(u)}applyToHost(e){this.applyStyles(),this.setAttribute(e,this.hostAttr,"")}createElement(e,t){let i=super.createElement(e,t);return super.setAttribute(i,this.contentAttr,""),i}};var nf=class n extends Hc{supportsDOMEvents=!0;static makeCurrent(){dy(new n)}onAndCancel(e,t,i,r){return e.addEventListener(t,i,r),()=>{e.removeEventListener(t,i,r)}}dispatchEvent(e,t){e.dispatchEvent(t)}remove(e){e.remove()}createElement(e,t){return t=t||this.getDefaultDocument(),t.createElement(e)}createHtmlDocument(){return document.implementation.createHTMLDocument("fakeTitle")}getDefaultDocument(){return document}isElementNode(e){return e.nodeType===Node.ELEMENT_NODE}isShadowRoot(e){return e instanceof DocumentFragment}getGlobalEventTarget(e,t){return t==="window"?window:t==="document"?e:t==="body"?e.body:null}getBaseHref(e){let t=F1();return t==null?null:k1(t)}resetBaseElement(){jc=null}getUserAgent(){return window.navigator.userAgent}getCookie(e){return fy(document.cookie,e)}},jc=null;function F1(){return jc=jc||document.head.querySelector("base"),jc?jc.getAttribute("href"):null}function k1(n){return new URL(n,document.baseURI).pathname}var oM=["alt","control","meta","shift"],U1={"\b":"Backspace","	":"Tab","\x7F":"Delete","\x1B":"Escape",Del:"Delete",Esc:"Escape",Left:"ArrowLeft",Right:"ArrowRight",Up:"ArrowUp",Down:"ArrowDown",Menu:"ContextMenu",Scroll:"ScrollLock",Win:"OS"},B1={alt:n=>n.altKey,control:n=>n.ctrlKey,meta:n=>n.metaKey,shift:n=>n.shiftKey},sM=(()=>{class n extends Vc{constructor(t){super(t)}supports(t){return n.parseEventName(t)!=null}addEventListener(t,i,r,o){let s=n.parseEventName(i),a=n.eventCallback(s.fullKey,r,this.manager.getZone());return this.manager.getZone().runOutsideAngular(()=>br().onAndCancel(t,s.domEventName,a,o))}static parseEventName(t){let i=t.toLowerCase().split("."),r=i.shift();if(i.length===0||!(r==="keydown"||r==="keyup"))return null;let o=n._normalizeKey(i.pop()),s="",a=i.indexOf("code");if(a>-1&&(i.splice(a,1),s="code."),oM.forEach(l=>{let u=i.indexOf(l);u>-1&&(i.splice(u,1),s+=l+".")}),s+=o,i.length!=0||o.length===0)return null;let c={};return c.domEventName=r,c.fullKey=s,c}static matchEventFullKeyCode(t,i){let r=U1[t.key]||t.key,o="";return i.indexOf("code.")>-1&&(r=t.code,o="code."),r==null||!r?!1:(r=r.toLowerCase(),r===" "?r="space":r==="."&&(r="dot"),oM.forEach(s=>{if(s!==r){let a=B1[s];a(t)&&(o+=s+".")}}),o+=r,o===i)}static eventCallback(t,i,r){return o=>{n.matchEventFullKeyCode(o,t)&&r.runGuarded(()=>i(o))}}static _normalizeKey(t){return t==="esc"?"escape":t}static \u0275fac=function(i){return new(i||n)(Ke(Yt))};static \u0275prov=ct({token:n,factory:n.\u0275fac})}return n})();async function xy(n,e,t){let i=he({rootComponent:n},H1(e,t));return qE(i)}function H1(n,e){return{platformRef:e?.platformRef,appProviders:[...W1,...n?.providers??[]],platformProviders:j1}}function V1(){nf.makeCurrent()}function z1(){return new gr}function G1(){return Dg(document),document}var j1=[{provide:Ec,useValue:QE},{provide:ad,useValue:V1,multi:!0},{provide:Yt,useFactory:G1}];var W1=[{provide:pc,useValue:"root"},{provide:gr,useFactory:z1},{provide:tf,useClass:Jd,multi:!0},{provide:tf,useClass:sM,multi:!0},_y,{provide:Jo,useClass:yy},{provide:yy,useExisting:Jo},gy,{provide:Zo,useExisting:_y},[]];var aM=(()=>{class n{_doc;constructor(t){this._doc=t}getTitle(){return this._doc.title}setTitle(t){this._doc.title=t||""}static \u0275fac=function(i){return new(i||n)(Ke(Yt))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})();var We="primary",el=Symbol("RouteTitle"),Ty=class{params;constructor(e){this.params=e||{}}has(e){return Object.hasOwn(this.params,e)}get(e){if(this.has(e)){let t=this.params[e];return Array.isArray(t)?t[0]:t}return null}getAll(e){if(this.has(e)){let t=this.params[e];return Array.isArray(t)?t:[t]}return[]}get keys(){return Object.keys(this.params)}};function na(n){return new Ty(n)}function Sy(n,e,t){for(let i=0;i<n.length;i++){let r=n[i],o=e[i];if(r[0]===":")t[r.substring(1)]=o;else if(r!==o.path)return!1}return!0}function q1(n,e,t){let i=t.path.split("/"),r=i.indexOf("**");if(r===-1){if(i.length>n.length||t.pathMatch==="full"&&(e.hasChildren()||i.length<n.length))return null;let c={},l=n.slice(0,i.length);return Sy(i,l,c)?{consumed:l,posParams:c}:null}if(r!==i.lastIndexOf("**"))return null;let o=i.slice(0,r),s=i.slice(r+1);if(o.length+s.length>n.length||t.pathMatch==="full"&&e.hasChildren()&&t.path!=="**")return null;let a={};return!Sy(o,n.slice(0,o.length),a)||!Sy(s,n.slice(n.length-s.length),a)?null:{consumed:n,posParams:a}}function lf(n){return new Promise((e,t)=>{n.pipe(dr()).subscribe({next:i=>e(i),error:i=>t(i)})})}function Y1(n,e){if(n.length!==e.length)return!1;for(let t=0;t<n.length;++t)if(!Qi(n[t],e[t]))return!1;return!0}function Qi(n,e){let t=n?Cy(n):void 0,i=e?Cy(e):void 0;if(!t||!i||t.length!=i.length)return!1;let r;for(let o=0;o<t.length;o++)if(r=t[o],!gM(n[r],e[r]))return!1;return!0}function Cy(n){return[...Object.keys(n),...Object.getOwnPropertySymbols(n)]}function gM(n,e){if(Array.isArray(n)&&Array.isArray(e)){if(n.length!==e.length)return!1;let t=[...n].sort(),i=[...e].sort();return t.every((r,o)=>i[o]===r)}else return n===e}function X1(n){return n.length>0?n[n.length-1]:null}function tl(n){return Tu(n)?n:Fc(n)?Wt(Promise.resolve(n)):Qe(n)}function yM(n){return Tu(n)?lf(n):Promise.resolve(n)}var Z1={exact:xM,subset:SM},vM={exact:K1,subset:J1,ignored:()=>!0},_M={paths:"exact",fragment:"ignored",matrixParams:"ignored",queryParams:"exact"},uf={paths:"subset",fragment:"ignored",matrixParams:"ignored",queryParams:"subset"};function cM(n,e,t){let i=he(he({},uf),t||{});return Z1[i.paths](n.root,e.root,i.matrixParams)&&vM[i.queryParams](n.queryParams,e.queryParams)&&!(i.fragment==="exact"&&n.fragment!==e.fragment)}function K1(n,e){return Qi(n,e)}function xM(n,e,t){if(!es(n.segments,e.segments)||!sf(n.segments,e.segments,t)||n.numberOfChildren!==e.numberOfChildren)return!1;for(let i in e.children)if(!n.children[i]||!xM(n.children[i],e.children[i],t))return!1;return!0}function J1(n,e){return Object.keys(e).length<=Object.keys(n).length&&Object.keys(e).every(t=>gM(n[t],e[t]))}function SM(n,e,t){return EM(n,e,e.segments,t)}function EM(n,e,t,i){if(n.segments.length>t.length){let r=n.segments.slice(0,t.length);return!(!es(r,t)||e.hasChildren()||!sf(r,t,i))}else if(n.segments.length===t.length){if(!es(n.segments,t)||!sf(n.segments,t,i))return!1;for(let r in e.children)if(!n.children[r]||!SM(n.children[r],e.children[r],i))return!1;return!0}else{let r=t.slice(0,n.segments.length),o=t.slice(n.segments.length);return!es(n.segments,r)||!sf(n.segments,r,i)||!n.children[We]?!1:EM(n.children[We],e,o,i)}}function sf(n,e,t){return e.every((i,r)=>vM[t](n[r].parameters,i.parameters))}var Oi=class{root;queryParams;fragment;_queryParamMap;constructor(e=new _t([],{}),t={},i=null){this.root=e,this.queryParams=t,this.fragment=i}get queryParamMap(){return this._queryParamMap??=na(this.queryParams),this._queryParamMap}toString(){return nN.serialize(this)}},_t=class{segments;children;parent=null;constructor(e,t){this.segments=e,this.children=t,Object.values(t).forEach(i=>i.parent=this)}hasChildren(){return this.numberOfChildren>0}get numberOfChildren(){return Object.keys(this.children).length}toString(){return af(this)}},Qo=class{path;parameters;_parameterMap;constructor(e,t){this.path=e,this.parameters=t}get parameterMap(){return this._parameterMap??=na(this.parameters),this._parameterMap}toString(){return bM(this)}};function Q1(n,e){return es(n,e)&&n.every((t,i)=>Qi(t.parameters,e[i].parameters))}function es(n,e){return n.length!==e.length?!1:n.every((t,i)=>t.path===e[i].path)}function eN(n,e){let t=[];return Object.entries(n.children).forEach(([i,r])=>{i===We&&(t=t.concat(e(r,i)))}),Object.entries(n.children).forEach(([i,r])=>{i!==We&&(t=t.concat(e(r,i)))}),t}var xf=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:()=>new ts})}return n})(),ts=class{parse(e){let t=new Ay(e);return new Oi(t.parseRootSegment(),t.parseQueryParams(),t.parseFragment())}serialize(e){let t=`/${Js(e.root,!0)}`;tN(t)&&(t="/");let i=sN(e.queryParams),r=typeof e.fragment=="string"?`#${rN(e.fragment)}`:"";return`${t}${i}${r}`}},lM="http://fake";function tN(n){try{let e=new URL(n,lM);return e.origin!==lM||e.pathname.startsWith("//")}catch{return!0}}var nN=new ts;function af(n){return n.segments.map(e=>bM(e)).join("/")}function Js(n,e){if(!n.hasChildren())return af(n);if(e){let t=n.children[We]?Js(n.children[We],!1):"",i=[];return Object.entries(n.children).forEach(([r,o])=>{r!==We&&i.push(`${r}:${Js(o,!1)}`)}),i.length>0?`${t}(${i.join("//")})`:t}else{if(Object.keys(n.children).length===1&&n.children[We]!=null)return`${af(n)}/${Js(n.children[We],!1)}`;let t=eN(n,(i,r)=>r===We?[iN(Js(n.children[We],!1))]:[`${r}:${Js(i,!1)}`]);return`${af(n)}/(${t.join("//")})`}}function iN(n){return n.replace(wM,e=>e.replace(/:/g,"%3A"))}function MM(n){return encodeURIComponent(n).replace(/%40/g,"@").replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",")}function rf(n){return MM(n).replace(/%3B/gi,";")}function rN(n){return encodeURI(n)}function Iy(n){return MM(n).replace(/\(/g,"%28").replace(/\)/g,"%29").replace(/%26/gi,"&")}function cf(n){return decodeURIComponent(n)}function uM(n){return cf(n.replace(/\+/g,"%20"))}function bM(n){return`${Iy(n.path)}${oN(n.parameters)}`}function oN(n){return Object.entries(n).map(([e,t])=>`;${Iy(e)}=${Iy(t)}`).join("")}function sN(n){let e=Object.entries(n).map(([t,i])=>Array.isArray(i)?i.map(r=>`${rf(t)}=${rf(r)}`).join("&"):`${rf(t)}=${rf(i)}`).filter(t=>t);return e.length?`?${e.join("&")}`:""}var Ey=1073741824;function df(n,e,t){Number(e)>=32&&!Object.hasOwn(n,Ey)&&(n[Ey]=t,delete n[Ey]),n[e]=t}var wM=/^[^\/()?;#]+/;function My(n){let e=n.match(wM);return e?e[0]:""}var aN=/^[^\/()?;=#]+/;function cN(n){let e=n.match(aN);return e?e[0]:""}var lN=/^[^=?&#]+/;function uN(n){let e=n.match(lN);return e?e[0]:""}var dN=/^[^&#]+/;function fN(n){let e=n.match(dN);return e?e[0]:""}var Ay=class{url;remaining;constructor(e){this.url=e,this.remaining=e}parseRootSegment(){for(;this.consumeOptional("/"););return this.remaining===""||this.peekStartsWith("?")||this.peekStartsWith("#")?new _t([],{}):new _t([],this.parseChildren())}parseQueryParams(){let e={};if(this.consumeOptional("?"))do this.parseQueryParam(e);while(this.consumeOptional("&"));return e}parseFragment(){return this.consumeOptional("#")?decodeURIComponent(this.remaining):null}parseChildren(e=0){if(e>50)throw new Ne(4010,!1);if(this.remaining==="")return{};this.consumeOptional("/");let t=[];for(this.peekStartsWith("(")||t.push(this.parseSegment());this.peekStartsWith("/")&&!this.peekStartsWith("//")&&!this.peekStartsWith("/(");)this.capture("/"),t.push(this.parseSegment());let i={};this.peekStartsWith("/(")&&(this.capture("/"),i=this.parseParens(!0,e));let r={};return this.peekStartsWith("(")&&(r=this.parseParens(!1,e)),(t.length>0||Object.keys(i).length>0)&&(r[We]=new _t(t,i)),r}parseSegment(){let e=My(this.remaining);if(e===""&&this.peekStartsWith(";"))throw new Ne(4009,!1);return this.capture(e),new Qo(cf(e),this.parseMatrixParams())}parseMatrixParams(){let e={};for(;this.consumeOptional(";");)this.parseParam(e);return e}parseParam(e){let t=cN(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let r=My(this.remaining);r&&(i=r,this.capture(i))}df(e,cf(t),cf(i))}parseQueryParam(e){let t=uN(this.remaining);if(!t)return;this.capture(t);let i="";if(this.consumeOptional("=")){let s=fN(this.remaining);s&&(i=s,this.capture(i))}let r=uM(t),o=uM(i);if(Object.hasOwn(e,r)){let s=e[r];Array.isArray(s)||(s=[s],e[r]=s),s.push(o)}else e[r]=o}parseParens(e,t){let i=Object.create(null);for(this.capture("(");!this.consumeOptional(")")&&this.remaining.length>0;){let r=My(this.remaining),o=this.remaining[r.length];if(o!=="/"&&o!==")"&&o!==";")throw new Ne(4010,!1);let s;r.indexOf(":")>-1?(s=r.slice(0,r.indexOf(":")),this.capture(s),this.capture(":")):e&&(s=We);let a=this.parseChildren(t+1),c=Object.keys(a).length===1&&a[We]?a[We]:new _t([],a);df(i,s??We,c),this.consumeOptional("//")}return i}peekStartsWith(e){return this.remaining.startsWith(e)}consumeOptional(e){return this.peekStartsWith(e)?(this.remaining=this.remaining.substring(e.length),!0):!1}capture(e){if(!this.consumeOptional(e))throw new Ne(4011,!1)}};function TM(n){return n.segments.length>0?new _t([],{[We]:n}):n}function CM(n){let e=Object.create(null);for(let[i,r]of Object.entries(n.children)){let o=CM(r);if(i===We&&o.segments.length===0&&o.hasChildren())for(let[s,a]of Object.entries(o.children))df(e,s,a);else(o.segments.length>0||o.hasChildren())&&df(e,i,o)}let t=new _t(n.segments,e);return hN(t)}function hN(n){if(n.numberOfChildren===1&&n.children[We]){let e=n.children[We];return new _t(n.segments.concat(e.segments),e.children)}return n}function ia(n){return n instanceof Oi}function pN(n,e,t=null,i=null,r=new ts){let o=IM(n);return AM(o,e,t,i,r)}function IM(n){let e;function t(o){let s={};for(let c of o.children){let l=t(c);s[c.outlet]=l}let a=new _t(o.url,s);return o===n&&(e=a),a}let i=t(n.root),r=TM(i);return e??r}function AM(n,e,t,i,r){let o=n;for(;o.parent;)o=o.parent;if(e.length===0)return by(o,o,o,t,i,r);let s=mN(e);if(s.toRoot())return by(o,o,new _t([],{}),t,i,r);let a=gN(s,o,n),c=a.processChildren?$c(a.segmentGroup,a.index,s.commands):DM(a.segmentGroup,a.index,s.commands);return by(o,a.segmentGroup,c,t,i,r)}function ff(n){return typeof n=="object"&&n!=null&&!n.outlets&&!n.segmentPath}function Zc(n){return typeof n=="object"&&n!=null&&n.outlets}function dM(n,e,t){n||="\u0275";let i=new Oi;return i.queryParams={[n]:e},t.parse(t.serialize(i)).queryParams[n]}function by(n,e,t,i,r,o){let s={};for(let[l,u]of Object.entries(i??{}))u!=null&&(s[l]=Array.isArray(u)?u.map(d=>dM(l,d,o)):dM(l,u,o));let a;n===e?a=t:a=RM(n,e,t);let c=TM(CM(a));return new Oi(c,s,r)}function RM(n,e,t){let i=Object.create(null);return Object.entries(n.children).forEach(([r,o])=>{o===e?i[r]=t:i[r]=RM(o,e,t)}),new _t(n.segments,i)}var hf=class{isAbsolute;numberOfDoubleDots;commands;constructor(e,t,i){if(this.isAbsolute=e,this.numberOfDoubleDots=t,this.commands=i,e&&i.length>0&&ff(i[0]))throw new Ne(4003,!1);let r=i.find(Zc);if(r&&r!==X1(i))throw new Ne(4004,!1)}toRoot(){return this.isAbsolute&&this.commands.length===1&&this.commands[0]=="/"}};function mN(n){if(typeof n[0]=="string"&&n.length===1&&n[0]==="/")return new hf(!0,0,n);let e=0,t=!1,i=n.reduce((r,o,s)=>{if(typeof o=="object"&&o!=null){if(o.outlets){let a={};return Object.entries(o.outlets).forEach(([c,l])=>{a[c]=typeof l=="string"?l.split("/"):l}),[...r,{outlets:a}]}if(o.segmentPath)return[...r,o.segmentPath]}return typeof o!="string"?[...r,o]:s===0?(o.split("/").forEach((a,c)=>{c==0&&a==="."||(c==0&&a===""?t=!0:a===".."?e++:a!=""&&r.push(a))}),r):[...r,o]},[]);return new hf(t,e,i)}var ea=class{segmentGroup;processChildren;index;constructor(e,t,i){this.segmentGroup=e,this.processChildren=t,this.index=i}};function gN(n,e,t){if(n.isAbsolute)return new ea(e,!0,0);if(!t)return new ea(e,!1,NaN);if(t.parent===null)return new ea(t,!0,0);let i=ff(n.commands[0])?0:1,r=t.segments.length-1+i;return yN(t,r,n.numberOfDoubleDots)}function yN(n,e,t){let i=n,r=e,o=t;for(;o>r;){if(o-=r,i=i.parent,!i)throw new Ne(4005,!1);r=i.segments.length}return new ea(i,!1,r-o)}function vN(n){return Zc(n[0])?n[0].outlets:{[We]:n}}function DM(n,e,t){if(n??=new _t([],{}),n.segments.length===0&&n.hasChildren())return $c(n,e,t);let i=_N(n,e,t),r=t.slice(i.commandIndex);if(i.match&&i.pathIndex<n.segments.length){let o=new _t(n.segments.slice(0,i.pathIndex),{});return o.children[We]=new _t(n.segments.slice(i.pathIndex),n.children),$c(o,0,r)}else return i.match&&r.length===0?new _t(n.segments,{}):i.match&&!n.hasChildren()?Ry(n,e,t):i.match?$c(n,0,r):Ry(n,e,t)}function $c(n,e,t){if(t.length===0)return new _t(n.segments,{});{let i=vN(t),r=Object.create(null);if(Object.keys(i).some(o=>o!==We)&&n.children[We]&&n.numberOfChildren===1&&n.children[We].segments.length===0){let o=$c(n.children[We],e,t);return new _t(n.segments,o.children)}return Object.entries(i).forEach(([o,s])=>{typeof s=="string"&&(s=[s]),s!==null&&(r[o]=DM(n.children[o],e,s))}),Object.entries(n.children).forEach(([o,s])=>{i[o]===void 0&&(r[o]=s)}),new _t(n.segments,r)}}function _N(n,e,t){let i=0,r=e,o={match:!1,pathIndex:0,commandIndex:0};for(;r<n.segments.length;){if(i>=t.length)return o;let s=n.segments[r],a=t[i];if(Zc(a))break;let c=`${a}`,l=i<t.length-1?t[i+1]:null;if(r>0&&c===void 0)break;if(c&&l&&typeof l=="object"&&l.outlets===void 0){if(!hM(c,l,s))return o;i+=2}else{if(!hM(c,{},s))return o;i++}r++}return{match:!0,pathIndex:r,commandIndex:i}}function Ry(n,e,t){let i=n.segments.slice(0,e),r=0;for(;r<t.length;){let o=t[r];if(Zc(o)){let c=xN(o.outlets);return new _t(i,c)}if(r===0&&ff(t[0])){let c=n.segments[e];i.push(new Qo(c.path,fM(t[0]))),r++;continue}let s=Zc(o)?o.outlets[We]:`${o}`,a=r<t.length-1?t[r+1]:null;s&&a&&ff(a)?(i.push(new Qo(s,fM(a))),r+=2):(i.push(new Qo(s,{})),r++)}return new _t(i,{})}function xN(n){let e={};return Object.entries(n).forEach(([t,i])=>{typeof i=="string"&&(i=[i]),i!==null&&(e[t]=Ry(new _t([],{}),0,i))}),e}function fM(n){let e={};return Object.entries(n).forEach(([t,i])=>e[t]=`${i}`),e}function hM(n,e,t){return n==t.path&&Qi(e,t.parameters)}var NM=new Fe(""),Dy=class{rootInjector;outlet=null;route=null;children;attachRef=null;get injector(){return this.route?.snapshot._environmentInjector??this.rootInjector}constructor(e){this.rootInjector=e,this.children=new ra(this.rootInjector)}resetChildren(){this.children=new ra(this.rootInjector)}},ra=(()=>{class n{rootInjector;contexts=new Map;constructor(t){this.rootInjector=t}onChildOutletCreated(t,i){let r=this.getOrCreateContext(t);r.outlet=i,this.contexts.set(t,r)}onChildOutletDestroyed(t){let i=this.getContext(t);i&&(i.outlet=null,i.attachRef=null)}onOutletDeactivated(){let t=this.contexts;return this.contexts=new Map,t}onOutletReAttached(t){this.contexts=t}getOrCreateContext(t){let i=this.getContext(t);return i||(i=new Dy(this.rootInjector),this.contexts.set(t,i)),i}getContext(t){return this.contexts.get(t)||null}static \u0275fac=function(i){return new(i||n)(Ke(pn))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),pf=class{_root;constructor(e){this._root=e}get root(){return this._root.value}parent(e){let t=this.pathFromRoot(e);return t.length>1?t[t.length-2]:null}children(e){let t=Ny(e,this._root);return t?t.children.map(i=>i.value):[]}firstChild(e){let t=Ny(e,this._root);return t&&t.children.length>0?t.children[0].value:null}siblings(e){let t=Py(e,this._root);return t.length<2?[]:t[t.length-2].children.map(r=>r.value).filter(r=>r!==e)}pathFromRoot(e){return Py(e,this._root).map(t=>t.value)}};function Ny(n,e){if(n===e.value)return e;for(let t of e.children){let i=Ny(n,t);if(i)return i}return null}function Py(n,e){if(n===e.value)return[e];for(let t of e.children){let i=Py(n,t);if(i.length)return i.unshift(e),i}return[]}var Ln=class{value;children;constructor(e,t){this.value=e,this.children=t}toString(){return`TreeNode(${this.value})`}};function Qs(n){let e={};return n&&n.children.forEach(t=>e[t.value.outlet]=t),e}var mf=class extends pf{snapshot;constructor(e,t){super(e),this.snapshot=t}toString(){return this.snapshot.toString()}};function PM(n,e){let t=SN(n,e),i=new fn([new Qo("",{})]),r=new fn({}),o=new fn({}),s=new fn({}),a=new fn(""),c=new ns(i,r,s,a,o,We,n,t.root);c.snapshot=t.root;let l=new Ln(c,[]),u=new mf(l,t);return Sf(u,l),u}function SN(n,e){let t={},i={},r={},s=new Kc([],t,r,"",i,We,n,null,{},e);return new gf("",new Ln(s,[]))}var ns=class{urlSubject;paramsSubject;queryParamsSubject;fragmentSubject;dataSubject;outlet;component;snapshot;_futureSnapshot;_routerState;_paramMap;_queryParamMap;title;url;params;queryParams;fragment;data;_ownResources;_ownRawResourcesSignal;_resourceContextSignal;resources;_localInjector;pending;paramsSignal;queryParamsSignal;paramMapSignal;queryParamMapSignal;fragmentSignal;dataSignal;constructor(e,t,i,r,o,s,a,c){this.urlSubject=e,this.paramsSubject=t,this.queryParamsSubject=i,this.fragmentSubject=r,this.dataSubject=o,this.outlet=s,this.component=a,this._futureSnapshot=c,this.title=this.dataSubject?.pipe(kt(l=>l[el]))??Qe(void 0),this.url=e,this.params=t,this.queryParams=i,this.fragment=r,this.data=o}get routeConfig(){return this._futureSnapshot.routeConfig}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=this.params.pipe(kt(e=>na(e))),this._paramMap}get queryParamMap(){return this._queryParamMap??=this.queryParams.pipe(kt(e=>na(e))),this._queryParamMap}toString(){return this.snapshot?this.snapshot.toString():`Future(${this._futureSnapshot})`}_setPending(e){this._futureSnapshot=e,this.pending?.set(!0)}},EN="always";function Jy(n,e,t){let i,{routeConfig:r}=n;return e!==null&&(t==="always"||r?.path===""||!e.component&&!e.routeConfig?.loadComponent)?i={params:Object.keys(n.params).length===0?e.params:Object.freeze(he(he({},e.params),n.params)),data:Object.freeze(he(he({},e.data),n.data)),resolve:he(he(he(he({},n.data),e.data),r?.data),n._resolvedData)}:i={params:Object.freeze(he({},n.params)),data:Object.freeze(he({},n.data)),resolve:he(he({},n.data),n._resolvedData??{})},r&&LM(r)&&(i.resolve[el]=r.title),i}var Kc=class{url;params;queryParams;fragment;data;outlet;component;routeConfig;_resolve;_resolvedData;_routerState;_paramMap;_queryParamMap;_environmentInjector;resources;get title(){return this.data?.[el]}constructor(e,t,i,r,o,s,a,c,l,u){this.url=e,this.params=t,this.queryParams=i,this.fragment=r,this.data=o,this.outlet=s,this.component=a,this.routeConfig=c,this._resolve=l,this._environmentInjector=u}get root(){return this._routerState.root}get parent(){return this._routerState.parent(this)}get firstChild(){return this._routerState.firstChild(this)}get children(){return this._routerState.children(this)}get pathFromRoot(){return this._routerState.pathFromRoot(this)}get paramMap(){return this._paramMap??=na(this.params),this._paramMap}get queryParamMap(){return this._queryParamMap??=na(this.queryParams),this._queryParamMap}toString(){let e=this.url.map(i=>i.toString()).join("/"),t=this.routeConfig?this.routeConfig.path:"";return`Route(url:'${e}', path:'${t}')`}},gf=class extends pf{url;constructor(e,t){super(t),this.url=e,Sf(this,t)}toString(){return OM(this._root)}};function Sf(n,e){e.value._routerState=n,e.children.forEach(t=>Sf(n,t))}function OM(n){let e=n.children.length>0?` { ${n.children.map(OM).join(", ")} } `:"";return`${n.value}${e}`}function wy(n){if(n.snapshot){let e=n.snapshot,t=n._futureSnapshot;n.snapshot=t,Qi(e.queryParams,t.queryParams)||n.queryParamsSubject.next(t.queryParams),e.fragment!==t.fragment&&n.fragmentSubject.next(t.fragment),Qi(e.params,t.params)||n.paramsSubject.next(t.params),Y1(e.url,t.url)||n.urlSubject.next(t.url),Qi(e.data,t.data)||n.dataSubject.next(t.data)}else n.snapshot=n._futureSnapshot,n.dataSubject.next(n._futureSnapshot.data)}function Oy(n,e){let t=Qi(n.params,e.params)&&Q1(n.url,e.url),i=!n.parent!=!e.parent;return t&&!i&&(!n.parent||Oy(n.parent,e.parent))}function LM(n){return typeof n.title=="string"||n.title===null}var MN=new Fe(""),FM=(()=>{class n{activated=null;get activatedComponentRef(){return this.activated}_activatedRoute=null;isErrorComponentActive=!1;name=We;activateEvents=new Nn;deactivateEvents=new Nn;attachEvents=new Nn;detachEvents=new Nn;routerOutletData=ly();parentContexts=oe(ra);location=oe(Ws);changeDetector=oe(uy);inputBinder=oe(Ef,{optional:!0});errorBoundaryHandler=oe(NM,{optional:!0});supportsBindingToComponentInputs=!0;ngOnChanges(t){if(t.name){let{firstChange:i,previousValue:r}=t.name;if(i)return;this.isTrackedInParentContexts(r)&&(this.deactivate(),this.parentContexts.onChildOutletDestroyed(r)),this.initializeOutletWithName()}}ngOnDestroy(){this.isTrackedInParentContexts(this.name)&&this.parentContexts.onChildOutletDestroyed(this.name),this.inputBinder?.unsubscribeFromRouteData(this)}isTrackedInParentContexts(t){return this.parentContexts.getContext(t)?.outlet===this}ngOnInit(){this.initializeOutletWithName()}initializeOutletWithName(){if(this.parentContexts.onChildOutletCreated(this.name,this),this.activated)return;let t=this.parentContexts.getContext(this.name);t?.route&&(t.attachRef?this.attach(t.attachRef,t.route):this.activateWith(t.route,t.injector))}get isActivated(){return!!this.activated}get component(){if(!this.activated)throw new Ne(4012,!1);return this.activated.instance}get activatedRoute(){if(!this.activated)throw new Ne(4012,!1);return this._activatedRoute}get activatedRouteData(){return this._activatedRoute?this._activatedRoute.snapshot.data:{}}detach(){if(!this.activated)throw new Ne(4012,!1);this.isErrorComponentActive=!1,this.location.detach();let t=this.activated;return this.activated=null,this._activatedRoute=null,this.detachEvents.emit(t.instance),t}attach(t,i){this.activated=t,this._activatedRoute=i,this.isErrorComponentActive=!1,this.location.insert(t.hostView),this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),this.attachEvents.emit(t.instance)}deactivate(){this._activatedRoute=null,this.destroyActivatedComponent()}activateWith(t,i){if(this.isActivated)throw new Ne(4013,!1);this._activatedRoute=t,this.isErrorComponentActive=!1;let o=t.snapshot.component,s=this.parentContexts.getOrCreateContext(this.name).children,a=this.errorBoundaryHandler,c=a?(u,d)=>{a.handleError(u,d,this,t,i,s)}:void 0,l;try{l=this.activateComponent(o,t,i,s,c)}catch(u){if(c){c(u);return}throw u}this.changeDetector.markForCheck(),this.activateEvents.emit(l.instance)}destroyActivatedComponent(){if(!this.activated)return;let t=this.component,i=this.isErrorComponentActive;this.inputBinder?.unsubscribeFromRouteData(this),this.activated.destroy(),this.activated=null,this.isErrorComponentActive=!1,i||this.deactivateEvents.emit(t)}activateComponent(t,i,r,o,s){let a=this.location.createComponent(t,{index:this.location.length,injector:new Ly(i,o,this.location.injector,this.routerOutletData),environmentInjector:r,onError:s});return this.activated=a,this.inputBinder?.bindActivatedRouteToOutletComponent(this,this.location.injector),a}static \u0275fac=function(i){return new(i||n)};static \u0275dir=Xg({type:n,selectors:[["router-outlet"]],inputs:{name:"name",routerOutletData:[1,"routerOutletData"]},outputs:{activateEvents:"activate",deactivateEvents:"deactivate",attachEvents:"attach",detachEvents:"detach"},exportAs:["outlet"],features:[Ig]})}return n})(),Ly=class{route;childContexts;parent;outletData;constructor(e,t,i,r){this.route=e,this.childContexts=t,this.parent=i,this.outletData=r}get(e,t){return e===ns?this.route:e===ra?this.childContexts:e===MN?this.outletData:this.parent.get(e,t)}},Ef=new Fe("");var kM=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275cmp=Sr({type:n,selectors:[["ng-component"]],exportAs:["emptyRouterOutlet"],decls:1,vars:0,template:function(i,r){i&1&&qs(0,"router-outlet")},dependencies:[FM],encapsulation:2,changeDetection:1})}return n})();function Qy(n){let e=n.children&&n.children.map(Qy),t=e?rt(he({},n),{children:e}):he({},n);return!t.component&&!t.loadComponent&&(e||t.loadChildren)&&t.outlet&&t.outlet!==We&&(t.component=kM),t}var qc="imperative",_n=(function(n){return n[n.NavigationStart=0]="NavigationStart",n[n.NavigationEnd=1]="NavigationEnd",n[n.NavigationCancel=2]="NavigationCancel",n[n.NavigationError=3]="NavigationError",n[n.RoutesRecognized=4]="RoutesRecognized",n[n.ResolveStart=5]="ResolveStart",n[n.ResolveEnd=6]="ResolveEnd",n[n.GuardsCheckStart=7]="GuardsCheckStart",n[n.GuardsCheckEnd=8]="GuardsCheckEnd",n[n.RouteConfigLoadStart=9]="RouteConfigLoadStart",n[n.RouteConfigLoadEnd=10]="RouteConfigLoadEnd",n[n.ChildActivationStart=11]="ChildActivationStart",n[n.ChildActivationEnd=12]="ChildActivationEnd",n[n.ActivationStart=13]="ActivationStart",n[n.ActivationEnd=14]="ActivationEnd",n[n.Scroll=15]="Scroll",n[n.NavigationSkipped=16]="NavigationSkipped",n})(_n||{}),mi=class{id;url;constructor(e,t){this.id=e,this.url=t}},oa=class extends mi{type=_n.NavigationStart;navigationTrigger;restoredState;constructor(e,t,i="imperative",r=null){super(e,t),this.navigationTrigger=i,this.restoredState=r}toString(){return`NavigationStart(id: ${this.id}, url: '${this.url}')`}},Qr=class extends mi{urlAfterRedirects;type=_n.NavigationEnd;constructor(e,t,i){super(e,t),this.urlAfterRedirects=i}toString(){return`NavigationEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}')`}},wn=(function(n){return n[n.Redirect=0]="Redirect",n[n.SupersededByNewNavigation=1]="SupersededByNewNavigation",n[n.NoDataFromResolver=2]="NoDataFromResolver",n[n.GuardRejected=3]="GuardRejected",n[n.Aborted=4]="Aborted",n})(wn||{}),yf=(function(n){return n[n.IgnoredSameUrlNavigation=0]="IgnoredSameUrlNavigation",n[n.IgnoredByUrlHandlingStrategy=1]="IgnoredByUrlHandlingStrategy",n})(yf||{}),Pi=class extends mi{reason;code;type=_n.NavigationCancel;constructor(e,t,i,r){super(e,t),this.reason=i,this.code=r}toString(){return`NavigationCancel(id: ${this.id}, url: '${this.url}')`}};function UM(n){return n instanceof Pi&&(n.code===wn.Redirect||n.code===wn.SupersededByNewNavigation)}var eo=class extends mi{reason;code;type=_n.NavigationSkipped;constructor(e,t,i,r){super(e,t),this.reason=i,this.code=r}},sa=class extends mi{error;target;type=_n.NavigationError;constructor(e,t,i,r){super(e,t),this.error=i,this.target=r}toString(){return`NavigationError(id: ${this.id}, url: '${this.url}', error: ${this.error})`}},vf=class extends mi{urlAfterRedirects;state;type=_n.RoutesRecognized;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`RoutesRecognized(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Fy=class extends mi{urlAfterRedirects;state;type=_n.GuardsCheckStart;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`GuardsCheckStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},ky=class extends mi{urlAfterRedirects;state;shouldActivate;type=_n.GuardsCheckEnd;constructor(e,t,i,r,o){super(e,t),this.urlAfterRedirects=i,this.state=r,this.shouldActivate=o}toString(){return`GuardsCheckEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state}, shouldActivate: ${this.shouldActivate})`}},Uy=class extends mi{urlAfterRedirects;state;type=_n.ResolveStart;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveStart(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},By=class extends mi{urlAfterRedirects;state;type=_n.ResolveEnd;constructor(e,t,i,r){super(e,t),this.urlAfterRedirects=i,this.state=r}toString(){return`ResolveEnd(id: ${this.id}, url: '${this.url}', urlAfterRedirects: '${this.urlAfterRedirects}', state: ${this.state})`}},Hy=class{route;type=_n.RouteConfigLoadStart;constructor(e){this.route=e}toString(){return`RouteConfigLoadStart(path: ${this.route.path})`}},Vy=class{route;type=_n.RouteConfigLoadEnd;constructor(e){this.route=e}toString(){return`RouteConfigLoadEnd(path: ${this.route.path})`}},zy=class{snapshot;type=_n.ChildActivationStart;constructor(e){this.snapshot=e}toString(){return`ChildActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Gy=class{snapshot;type=_n.ChildActivationEnd;constructor(e){this.snapshot=e}toString(){return`ChildActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},jy=class{snapshot;type=_n.ActivationStart;constructor(e){this.snapshot=e}toString(){return`ActivationStart(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}},Wy=class{snapshot;type=_n.ActivationEnd;constructor(e){this.snapshot=e}toString(){return`ActivationEnd(path: '${this.snapshot.routeConfig&&this.snapshot.routeConfig.path||""}')`}};var aa=class{},Jc=class{},ca=class{url;navigationBehaviorOptions;constructor(e,t){this.url=e,this.navigationBehaviorOptions=t}};function bN(n){return!(n instanceof aa)&&!(n instanceof ca)&&!(n instanceof Jc)}function wN(n,e,t){let i=new Set,r=Qc(n,e._root,t?t._root:void 0,i);return{newlyCreatedRoutes:i,state:new mf(r,e)}}function Qc(n,e,t,i){if(t&&n.shouldReuseRoute(e.value,t.value.snapshot)){let r=t.value;r._setPending(e.value);let o=TN(n,e,t,i);return new Ln(r,o)}else{if(n.shouldAttach(e.value)){let s=n.retrieve(e.value);if(s!==null){let a=s.route;return a.value._setPending(e.value),a.children=e.children.map(c=>Qc(n,c,void 0,i)),a}}let r=CN(e.value);r._setPending(e.value),i.add(r);let o=e.children.map(s=>Qc(n,s,void 0,i));return new Ln(r,o)}}function TN(n,e,t,i){return e.children.map(r=>{for(let o of t.children)if(n.shouldReuseRoute(r.value,o.value.snapshot))return Qc(n,r,o,i);return Qc(n,r,void 0,i)})}function CN(n){return new ns(new fn(n.url),new fn(n.params),new fn(n.queryParams),new fn(n.fragment),new fn(n.data),n.outlet,n.component,n)}var to=class n extends Error{redirectTo;navigationBehaviorOptions;constructor(e,t){super(),this.redirectTo=e,this.navigationBehaviorOptions=t,Object.setPrototypeOf(this,n.prototype)}},BM="ngNavigationCancelingError";function Yc(n,e){let{redirectTo:t,navigationBehaviorOptions:i}=ia(e)?{redirectTo:e,navigationBehaviorOptions:void 0}:e,r=HM(!1,wn.Redirect);return r.url=t,r.navigationBehaviorOptions=i,r}function HM(n,e){let t=new Error(`NavigationCancelingError: ${n||""}`);return t[BM]=!0,t.cancellationCode=e,t}function IN(n){return VM(n)&&ia(n.url)}function VM(n){return!!n&&n[BM]}var $y=class{routeReuseStrategy;futureState;currState;forwardEvent;inputBindingEnabled;constructor(e,t,i,r,o){this.routeReuseStrategy=e,this.futureState=t,this.currState=i,this.forwardEvent=r,this.inputBindingEnabled=o}activate(e){Sf(this.futureState,this.futureState._root);let t=this.futureState._root,i=this.currState?this.currState._root:null;this.deactivateChildRoutes(t,i,e),wy(this.futureState.root),this.activateChildRoutes(t,i,e)}deactivateChildRoutes(e,t,i){let r=Qs(t);e.children.forEach(o=>{let s=o.value.outlet;this.deactivateRoutes(o,r[s],i),delete r[s]}),Object.values(r).forEach(o=>{this.deactivateRouteAndItsChildren(o,i)})}deactivateRoutes(e,t,i){let r=e.value,o=t?t.value:null;if(r===o)if(r.component){let s=i.getContext(r.outlet);s&&this.deactivateChildRoutes(e,t,s.children)}else this.deactivateChildRoutes(e,t,i);else o&&this.deactivateRouteAndItsChildren(t,i)}deactivateRouteAndItsChildren(e,t){!t.getContext(e.value.outlet)?.outlet?.isErrorComponentActive&&e.value.component&&this.routeReuseStrategy.shouldDetach(e.value.snapshot)?this.detachAndStoreRouteSubtree(e,t):this.deactivateRouteAndOutlet(e,t)}detachAndStoreRouteSubtree(e,t){let i=t.getContext(e.value.outlet),r=i&&e.value.component?i.children:t,o=Qs(e);for(let s of Object.values(o))this.deactivateRouteAndItsChildren(s,r);if(i&&i.outlet){let s=i.outlet.detach(),a=i.children.contexts;i.resetChildren(),this.routeReuseStrategy.store(e.value.snapshot,{componentRef:s,route:e,contexts:a})}}deactivateRouteAndOutlet(e,t){let i=t.getContext(e.value.outlet),r=i&&e.value.component?i.children:t,o=Qs(e);for(let s of Object.values(o))this.deactivateRouteAndItsChildren(s,r);i&&(i.outlet&&(i.outlet.deactivate(),i.children.onOutletDeactivated()),i.attachRef=null,i.route=null),e.value._localInjector?.destroy()}activateChildRoutes(e,t,i){let r=Qs(t);e.children.forEach(o=>{this.activateRoutes(o,r[o.value.outlet],i),this.forwardEvent(new Wy(o.value.snapshot))}),e.children.length&&this.forwardEvent(new Gy(e.value.snapshot))}activateRoutes(e,t,i){let r=e.value,o=t?t.value:null;if(wy(r),r===o)if(r.component){let s=i.getOrCreateContext(r.outlet);s.outlet?.isErrorComponentActive&&(s.outlet.deactivate(),s.outlet.activateWith(r,s.injector)),this.activateChildRoutes(e,t,s.children)}else this.activateChildRoutes(e,t,i);else if(r.component){let s=i.getOrCreateContext(r.outlet);if(this.routeReuseStrategy.shouldAttach(r.snapshot)){let a=this.routeReuseStrategy.retrieve(r.snapshot);this.routeReuseStrategy.store(r.snapshot,null),s.children.onOutletReAttached(a.contexts),s.attachRef=a.componentRef,s.route=a.route.value,s.outlet&&s.outlet.attach(a.componentRef,a.route.value),wy(a.route.value),this.activateChildRoutes(e,null,s.children)}else s.attachRef=null,s.route=r,s.outlet&&s.outlet.activateWith(r,s.injector),this.activateChildRoutes(e,null,s.children)}else this.activateChildRoutes(e,null,i)}},_f=class{path;route;constructor(e){this.path=e,this.route=this.path[this.path.length-1]}},ta=class{component;route;constructor(e,t){this.component=e,this.route=t}};function AN(n,e,t){let i=n._root,r=e?e._root:null;return Wc(i,r,t,[i.value])}function RN(n){let e=n.routeConfig?n.routeConfig.canActivateChild:null;return!e||e.length===0?null:{node:n,guards:e}}function ua(n,e){let t=Symbol(),i=e.get(n,t);return i===t?typeof n=="function"&&!cm(n)?n:e.get(n):i}function Wc(n,e,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let o=Qs(e);return n.children.forEach(s=>{DN(s,o[s.value.outlet],t,i.concat([s.value]),r),delete o[s.value.outlet]}),Object.entries(o).forEach(([s,a])=>Xc(a,t.getContext(s),t,r)),r}function DN(n,e,t,i,r={canDeactivateChecks:[],canActivateChecks:[]}){let o=n.value,s=e?e.value:null,a=t?t.getContext(n.value.outlet):null;if(s&&o.routeConfig===s.routeConfig){let c=NN(s,o,o.routeConfig.runGuardsAndResolvers);c?r.canActivateChecks.push(new _f(i)):(o.data=s.data,o._resolvedData=s._resolvedData),o.component?Wc(n,e,a?a.children:null,i,r):Wc(n,e,t,i,r),c&&a&&a.outlet&&a.outlet.isActivated&&r.canDeactivateChecks.push(new ta(a.outlet.component,s))}else s&&Xc(e,a,t,r),r.canActivateChecks.push(new _f(i)),o.component?Wc(n,null,a?a.children:null,i,r):Wc(n,null,t,i,r);return r}function NN(n,e,t){if(typeof t=="function")return mn(e._environmentInjector,()=>t(n,e));switch(t){case"pathParamsChange":return!es(n.url,e.url);case"pathParamsOrQueryParamsChange":return!es(n.url,e.url)||!Qi(n.queryParams,e.queryParams);case"always":return!0;case"paramsOrQueryParamsChange":return!Oy(n,e)||!Qi(n.queryParams,e.queryParams);default:return!Oy(n,e)}}function Xc(n,e,t,i){let r=Qs(n),o=n.value;Object.entries(r).forEach(([s,a])=>{o.component?e?Xc(a,e.children.getContext(s),e.children,i):Xc(a,null,null,i):Xc(a,t?t.getContext(s):null,t,i)}),o.component?e&&e.outlet&&e.outlet.isActivated?i.canDeactivateChecks.push(new ta(e.outlet.component,o)):i.canDeactivateChecks.push(new ta(null,o)):i.canDeactivateChecks.push(new ta(null,o))}function nl(n){return typeof n=="function"}function PN(n){return typeof n=="boolean"}function ON(n){return n&&nl(n.canLoad)}function LN(n){return n&&nl(n.canActivate)}function FN(n){return n&&nl(n.canActivateChild)}function kN(n){return n&&nl(n.canDeactivate)}function UN(n){return n&&nl(n.canMatch)}function zM(n){return n instanceof Fo||n?.name==="EmptyError"}var of=Symbol("INITIAL_VALUE");function la(){return Gn(n=>Cu(n.map(e=>e.pipe(Hr(1),ws(t=>{if(t instanceof to)return Qe(t);throw t}),Wp(of)))).pipe(kt(e=>{for(let t of e)if(t!==!0){if(t===of)return of;if(t===!1||BN(t))return t}return!0}),ur(e=>e!==of),Hr(1)))}function BN(n){return ia(n)||n instanceof to}function GM(n){return new ot(e=>{if(n.aborted){e.next(),e.complete();return}let t=()=>{e.next(),e.complete()};return n.addEventListener("abort",t),()=>n.removeEventListener("abort",t)})}function jM(n){return sc(GM(n))}function HN(n){return Dn(e=>{let{targetSnapshot:t,currentSnapshot:i,guards:{canActivateChecks:r,canDeactivateChecks:o}}=e;return o.length===0&&r.length===0?Qe(rt(he({},e),{guardsResult:!0})):VN(o,t,i).pipe(Dn(s=>s&&PN(s)?zN(t,r,n):Qe(s)),kt(s=>rt(he({},e),{guardsResult:s})))})}function VN(n,e,t){return Wt(n).pipe(Dn(i=>qN(i.component,i.route,t,e)),dr(i=>i!==!0,!0))}function zN(n,e,t){return Wt(e).pipe(Iu(i=>bs(jN(i.route.parent,t),GN(i.route,t),$N(n,i.path),WN(n,i.route))),dr(i=>i!==!0,!0))}function GN(n,e){return n!==null&&e&&e(new jy(n)),Qe(!0)}function jN(n,e){return n!==null&&e&&e(new zy(n)),Qe(!0)}function WN(n,e){let t=e.routeConfig?e.routeConfig.canActivate:null;if(!t||t.length===0)return Qe(!0);let i=t.map(r=>oc(()=>{let o=e._environmentInjector,s=ua(r,o),a=LN(s)?s.canActivate(e,n):mn(o,()=>s(e,n));return tl(a).pipe(dr())}));return Qe(i).pipe(la())}function $N(n,e){let t=e[e.length-1],r=e.slice(0,e.length-1).reverse().map(o=>RN(o)).filter(o=>o!==null).map(o=>oc(()=>{let s=o.guards.map(a=>{let c=o.node._environmentInjector,l=ua(a,c),u=FN(l)?l.canActivateChild(t,n):mn(c,()=>l(t,n));return tl(u).pipe(dr())});return Qe(s).pipe(la())}));return Qe(r).pipe(la())}function qN(n,e,t,i){let r=e&&e.routeConfig?e.routeConfig.canDeactivate:null;if(!r||r.length===0)return Qe(!0);let o=r.map(s=>{let a=e._environmentInjector,c=ua(s,a);return ev(()=>kN(c)?c.canDeactivate(n,e,t,i):mn(a,()=>c(n,e,t,i))).pipe(dr())});return Qe(o).pipe(la())}function YN(n,e,t,i,r){let o=e.canLoad;if(o===void 0||o.length===0)return Qe(!0);let s=o.map(a=>{let c=ua(a,n),l=ev(()=>ON(c)?c.canLoad(e,t):mn(n,()=>c(e,t)));return r?l.pipe(jM(r)):l});return Qe(s).pipe(la(),WM(i))}function ev(n){try{return tl(n())}catch(e){return new ot(t=>t.error(e))}}function WM(n){return fu(ai(e=>{if(typeof e!="boolean")throw Yc(n,e)}),kt(e=>e===!0))}function XN(n,e,t,i,r,o){let s=e.canMatch;if(!s||s.length===0)return Qe(!0);let a=s.map(c=>{let l=ua(c,n);return ev(()=>UN(l)?l.canMatch(e,t,r):mn(n,()=>l(e,t,r))).pipe(jM(o))});return Qe(a).pipe(la(),WM(i))}function ZN(n){return Gn(e=>{let t=$M(e.targetRouterState._root,n);return t.length===0?Qe(e):Wt(Promise.all(t).then(()=>e))})}function $M(n,e){let t=[],i=n.value,r=i._futureSnapshot;if(r.routeConfig?._loadedComponent)r.component=r.routeConfig._loadedComponent,i.component=r.routeConfig._loadedComponent;else if(r.routeConfig?.loadComponent){let o=r._environmentInjector;t.push(e.loadComponent(o,r.routeConfig).then(s=>{r.component=s,i.component=s}))}for(let o of n.children)t.push(...$M(o,e));return t}var Ji=class{urlTree;constructor(e){this.urlTree=e}};function KN(n){throw new Ne(4e3,!1)}function JN(n){throw HM(!1,wn.GuardRejected)}var qy=class{urlSerializer;urlTree;constructor(e,t){this.urlSerializer=e,this.urlTree=t}async lineralizeSegments(e,t){let i=[],r=t.root;for(;;){if(i=i.concat(r.segments),r.numberOfChildren===0)return i;if(r.numberOfChildren>1||!r.children[We])throw KN(`${e.redirectTo}`);r=r.children[We]}}async applyRedirectCommands(e,t,i,r,o){let s=await QN(t,r,o);if(s instanceof Oi)return new Ji(s);let a=this.applyRedirectCreateUrlTree(s,this.urlSerializer.parse(s),e,i);return s[0]==="/"?new Ji(a):a}applyRedirectCreateUrlTree(e,t,i,r){let o=this.createSegmentGroup(e,t.root,i,r);return new Oi(o,this.createQueryParams(t.queryParams,this.urlTree.queryParams),t.fragment)}createQueryParams(e,t){let i={};return Object.entries(e).forEach(([r,o])=>{if(typeof o=="string"&&o[0]===":"){let a=o.substring(1);i[r]=t[a]}else i[r]=o}),i}createSegmentGroup(e,t,i,r){let o=this.createSegments(e,t.segments,i,r),s=Object.create(null);return Object.entries(t.children).forEach(([a,c])=>{s[a]=this.createSegmentGroup(e,c,i,r)}),new _t(o,s)}createSegments(e,t,i,r){return t.map(o=>o.path[0]===":"?this.findPosParam(e,o,r):this.findOrReturn(o,i))}findPosParam(e,t,i){let r=i[t.path.substring(1)];if(!r)throw new Ne(4001,!1);return r}findOrReturn(e,t){let i=0;for(let r of t){if(r.path===e.path)return t.splice(i),r;i++}return e}};function QN(n,e,t){if(typeof n=="string")return Promise.resolve(n);let i=n;return lf(tl(mn(t,()=>i(e))))}function qM(n,e){return n.providers&&!n._injector&&(n._injector=kc(n.providers,e,`Route: ${n.path}`)),n._injector??e}function er(n){return n.outlet||We}function eP(n,e){let t=n.filter(i=>er(i)===e);return t.push(...n.filter(i=>er(i)!==e)),t}var Yy={matched:!1,consumedSegments:[],remainingSegments:[],parameters:{},positionalParamSegments:{}};function YM(n){return{routeConfig:n.routeConfig,url:n.url,params:n.params,queryParams:n.queryParams,fragment:n.fragment,data:n.data,outlet:n.outlet,title:n.title,paramMap:n.paramMap,queryParamMap:n.queryParamMap}}function tP(n,e,t,i,r,o,s){let a=XM(n,e,t);if(!a.matched)return Qe(a);let c=YM(o(a));return i=qM(e,i),XN(i,e,t,r,c,s).pipe(kt(l=>l===!0?a:he({},Yy)))}function XM(n,e,t){if(e.path==="")return e.pathMatch==="full"&&(n.hasChildren()||t.length>0)?he({},Yy):{matched:!0,consumedSegments:[],remainingSegments:t,parameters:{},positionalParamSegments:{}};let r=(e.matcher||q1)(t,n,e);if(!r)return he({},Yy);let o={};Object.entries(r.posParams??{}).forEach(([a,c])=>{o[a]=c.path});let s=r.consumed.length>0?he(he({},o),r.consumed[r.consumed.length-1].parameters):o;return{matched:!0,consumedSegments:r.consumed,remainingSegments:t.slice(r.consumed.length),parameters:s,positionalParamSegments:r.posParams??{}}}function pM(n,e,t,i){return t.length>0&&rP(n,t,i)?{segmentGroup:new _t(e,iP(i,new _t(t,n.children))),slicedSegments:[]}:t.length===0&&oP(n,t,i)?{segmentGroup:new _t(n.segments,nP(n,t,i,n.children)),slicedSegments:t}:{segmentGroup:new _t(n.segments,n.children),slicedSegments:t}}function nP(n,e,t,i){let r={};for(let o of t)if(Mf(n,e,o)&&!i[er(o)]){let s=new _t([],{});r[er(o)]=s}return he(he({},i),r)}function iP(n,e){let t={};t[We]=e;for(let i of n)if(i.path===""&&er(i)!==We){let r=new _t([],{});t[er(i)]=r}return t}function rP(n,e,t){return t.some(i=>Mf(n,e,i)&&er(i)!==We)}function oP(n,e,t){return t.some(i=>Mf(n,e,i))}function Mf(n,e,t){return(n.hasChildren()||e.length>0)&&t.pathMatch==="full"?!1:t.path===""}function sP(n,e,t){return e.length===0&&!n.hasChildren()}var Xy=class{},Wn=class{segmentGroup;constructor(e=null){this.segmentGroup=e}};async function aP(n,e,t,i,r,o,s,a){return new Zy(n,e,t,i,r,s,o,a).recognize()}var cP=31,Zy=class{injector;configLoader;rootComponentType;config;urlTree;paramsInheritanceStrategy;urlSerializer;abortSignal;applyRedirects;absoluteRedirectCount=0;allowRedirects=!0;queryParams;constructor(e,t,i,r,o,s,a,c){this.injector=e,this.configLoader=t,this.rootComponentType=i,this.config=r,this.urlTree=o,this.paramsInheritanceStrategy=s,this.urlSerializer=a,this.abortSignal=c,this.applyRedirects=new qy(this.urlSerializer,this.urlTree),this.queryParams=Object.freeze(he({},this.urlTree.queryParams))}noMatchError(e){return new Ne(4002,`'${e.segmentGroup}'`)}async recognize(){let e=pM(this.urlTree.root,[],[],this.config).segmentGroup,{children:t,rootSnapshot:i}=await this.match(e),r=new Ln(i,t),o=new gf("",r),s=pN(i,[],this.urlTree.queryParams,this.urlTree.fragment);return s.queryParams=this.urlTree.queryParams,o.url=this.urlSerializer.serialize(s),{state:o,tree:s}}async match(e){let t=new Kc([],Object.freeze({}),this.queryParams,this.urlTree.fragment,Object.freeze({}),We,this.rootComponentType,null,{},this.injector),i=await this.processSegmentGroup(this.injector,this.config,e,We,t);if(i instanceof Ji)return this.absoluteRedirectCount++,this.absoluteRedirectCount>cP&&(this.allowRedirects=!1),this.urlTree=i.urlTree,this.queryParams=Object.freeze(he({},this.urlTree.queryParams)),this.match(i.urlTree.root);if(i instanceof Wn)throw this.noMatchError(i);return{children:i,rootSnapshot:t}}async processSegmentGroup(e,t,i,r,o){if(i.segments.length===0&&i.hasChildren())return this.processChildren(e,t,i,o);let s=await this.processSegment(e,t,i,i.segments,r,!0,o);return s instanceof Wn||s instanceof Ji?s:s instanceof Ln?[s]:[]}async processChildren(e,t,i,r){let o=[];for(let c of Object.keys(i.children))c==="primary"?o.unshift(c):o.push(c);let s=[];for(let c of o){let l=i.children[c],u=eP(t,c),d=await this.processSegment(e,u,l,l.segments,c,!0,r);if(d instanceof Wn||d instanceof Ji)return d;d instanceof Ln&&s.push(d)}let a=ZM(s);return lP(a),a}async processSegment(e,t,i,r,o,s,a){for(let c of t)try{let l=await this.processSegmentAgainstRoute(c._injector??e,t,c,i,r,o,s,a);if(l instanceof Wn)continue;return l}catch(l){if(zM(l))continue;throw l}return sP(i,r)?new Xy:new Wn(i)}async processSegmentAgainstRoute(e,t,i,r,o,s,a,c){return er(i)!==s&&(s===We||!Mf(r,o,i)||!i.children?.length&&!i.loadChildren||o.length===0&&!r.hasChildren())?new Wn:i.redirectTo===void 0?this.matchSegmentAgainstRoute(e,r,i,o,s,c):this.allowRedirects&&a?this.expandSegmentAgainstRouteUsingRedirect(e,r,t,i,o,s,c):new Wn}async expandSegmentAgainstRouteUsingRedirect(e,t,i,r,o,s,a){let{matched:c,parameters:l,consumedSegments:u,positionalParamSegments:d,remainingSegments:f}=XM(t,r,o);if(!c)return new Wn;let h=this.createSnapshot(e,r,o,l,a);if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let g=await this.applyRedirects.applyRedirectCommands(u,r.redirectTo,d,YM(h),e);if(g instanceof Ji)return g;let _=await this.applyRedirects.lineralizeSegments(r,g);return this.processSegment(e,i,t,_.concat(f),s,!1,a)}createSnapshot(e,t,i,r,o){let s=new Kc(i,r,this.queryParams,this.urlTree.fragment,fP(t),er(t),t.component??t._loadedComponent??null,t,hP(t),e),a=Jy(s,o,this.paramsInheritanceStrategy);return s.params=a.params,s.data=a.data,s}async matchSegmentAgainstRoute(e,t,i,r,o,s){if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);let a=I=>this.createSnapshot(e,i,I.consumedSegments,I.parameters,s),c=await lf(tP(t,i,r,e,this.urlSerializer,a,this.abortSignal));if(i.path==="**"&&(t.children={}),!c?.matched)return new Wn;e=qM(i,e);let{routes:l}=await this.getChildConfig(e,i,r),u=i._loadedInjector??e,{parameters:d,consumedSegments:f,remainingSegments:h}=c,g=this.createSnapshot(e,i,f,d,s),_=er(i)===o,{segmentGroup:p,slicedSegments:m}=_?pM(t,f,h,l):{segmentGroup:t,slicedSegments:h};if(_&&m.length===0&&p.hasChildren()){let I=await this.processChildren(u,l,p,g);return I instanceof Wn||I instanceof Ji?I:new Ln(g,I)}if(_&&l.length===0&&m.length===0)return new Ln(g,[]);let S=await this.processSegment(u,l,p,m,_?We:o,!0,g);return S instanceof Wn||S instanceof Ji?S:!_&&!(S instanceof Ln)?new Wn:new Ln(g,S instanceof Ln?[S]:[])}async getChildConfig(e,t,i){if(t.children)return{routes:t.children,injector:e};if(t.loadChildren){if(t._loadedRoutes!==void 0){let o=t._loadedNgModuleFactory;return o&&!t._loadedInjector&&(t._loadedInjector=o.create(e).injector),{routes:t._loadedRoutes,injector:t._loadedInjector}}if(this.abortSignal.aborted)throw new Error(this.abortSignal.reason);if(await lf(YN(e,t,i,this.urlSerializer,this.abortSignal))){let o=await this.configLoader.loadChildren(e,t);return t._loadedRoutes=o.routes,t._loadedInjector=o.injector,t._loadedNgModuleFactory=o.factory,o}throw JN(t)}return{routes:[],injector:e}}};function lP(n){n.sort((e,t)=>e.value.outlet===We?-1:t.value.outlet===We?1:e.value.outlet.localeCompare(t.value.outlet))}function uP(n){let e=n.value.routeConfig;return e&&e.path===""}function ZM(n){let e=[],t=new Set;for(let r of n){if(!uP(r)){e.push(r);continue}let o=e.find(s=>r.value.routeConfig===s.value.routeConfig);o!==void 0?(o.children.push(...r.children),t.add(o)):e.push(r)}for(let r of t){let o=ZM(r.children);e.push(new Ln(r.value,o))}let i=e.filter(r=>!t.has(r));return dP(i),i}function dP(n){let e=Object.create(null);n.forEach(t=>{let i=e[t.value.outlet];if(i){let r=i.url.map(s=>s.toString()).join("/"),o=t.value.url.map(s=>s.toString()).join("/");throw new Ne(4006,!1)}e[t.value.outlet]=t.value})}function fP(n){return n.data||{}}function hP(n){return n.resolve||{}}function pP(n,e,t,i,r,o,s){return Dn(async a=>{let{state:c,tree:l}=await aP(n,e,t,i,a.extractedUrl,r,o,s);return rt(he({},a),{targetSnapshot:c,urlAfterRedirects:l})})}function mP(n){return Dn(e=>{let{targetSnapshot:t,guards:{canActivateChecks:i}}=e;if(!i.length)return Qe(e);let r=new Set(i.map(a=>a.route)),o=new Set;for(let a of r)if(!o.has(a))for(let c of KM(a))o.add(c);let s=0;return Wt(o).pipe(Iu(a=>r.has(a)?gP(a,t,n):(a.data=Jy(a,a.parent,n).resolve,Qe(void 0))),ai(()=>s++),Au(1),Dn(a=>s===o.size?Qe(e):hn))})}function KM(n){let e=n.children.map(t=>KM(t)).flat();return[n,...e]}function gP(n,e,t){let i=n.routeConfig,r=i?.title!==void 0&&!LM(i)?rt(he({},n._resolve),{[el]:i.title}):n._resolve;return oc(()=>(n.data=Jy(n,n.parent,t).resolve,yP(r,n,e).pipe(kt(o=>(n._resolvedData=o,n.data=he(he({},n.data),o),null)))))}function yP(n,e,t){let i=Cy(n);if(i.length===0)return Qe({});let r={};return Wt(i).pipe(Dn(o=>vP(n[o],e,t).pipe(dr(),ai(s=>{if(s instanceof to)throw Yc(new ts,s);r[o]=s}))),Au(1),kt(()=>r),ws(o=>zM(o)?hn:Gp(o)))}function vP(n,e,t){let i=e._environmentInjector,r=ua(n,i),o=r.resolve?r.resolve(e,t):mn(i,()=>r(e,t));return tl(o)}var JM=new Fe("");function QM(n){return Gn(e=>{let t=n(e);return t?Wt(t).pipe(kt(()=>e)):Qe(e)})}var eb=(()=>{class n{buildTitle(t){let i,r=t.root;for(;r!==void 0;)i=this.getResolvedTitleForRoute(r)??i,r=r.children.find(o=>o.outlet===We);return i}getResolvedTitleForRoute(t){return t.data[el]}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:()=>oe(_P)})}return n})(),_P=(()=>{class n extends eb{title;constructor(t){super(),this.title=t}updateTitle(t){let i=this.buildTitle(t);i!==void 0&&this.title.setTitle(i)}static \u0275fac=function(i){return new(i||n)(Ke(aM))};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})}return n})(),bf=new Fe("",{factory:()=>({})}),wf=new Fe(""),tb=(()=>{class n{componentLoaders=new WeakMap;childrenLoaders=new WeakMap;onLoadStartListener;onLoadEndListener;compiler=oe(oy);async loadComponent(t,i){if(this.componentLoaders.get(i))return this.componentLoaders.get(i);if(i._loadedComponent)return Promise.resolve(i._loadedComponent);this.onLoadStartListener&&this.onLoadStartListener(i);let r=(async()=>{try{let o=await yM(mn(t,()=>i.loadComponent())),s=await nb(cy(o));return this.onLoadEndListener&&this.onLoadEndListener(i),i._loadedComponent=s,s}finally{this.componentLoaders.delete(i)}})();return this.componentLoaders.set(i,r),r}loadChildren(t,i){if(this.childrenLoaders.get(i))return this.childrenLoaders.get(i);if(i._loadedRoutes)return Promise.resolve({routes:i._loadedRoutes,injector:i._loadedInjector});this.onLoadStartListener&&this.onLoadStartListener(i);let r=(async()=>{try{let o=await xP(i,this.compiler,t,this.onLoadEndListener);return i._loadedRoutes=o.routes,i._loadedInjector=o.injector,i._loadedNgModuleFactory=o.factory,o}finally{this.childrenLoaders.delete(i)}})();return this.childrenLoaders.set(i,r),r}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();async function xP(n,e,t,i){let r=await yM(mn(t,()=>n.loadChildren())),o=await nb(cy(r)),s;o instanceof zd||Array.isArray(o)?s=o:s=await e.compileModuleAsync(o),i&&i(n);let a,c,l=!1,u;return Array.isArray(s)?(c=s,l=!0):(a=s.create(t).injector,u=s,c=a.get(wf,[],{optional:!0,self:!0}).flat()),{routes:c.map(Qy),injector:a,factory:u}}async function nb(n){return n}var tv=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:()=>oe(SP)})}return n})(),SP=(()=>{class n{shouldProcessUrl(t){return!0}extract(t){return t}merge(t,i){return t}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})(),ib=new Fe("");var EP=()=>{},rb=new Fe(""),ob=(()=>{class n{currentNavigation=bn(null,{equal:()=>!1});currentTransition=null;lastSuccessfulNavigation=bn(null);events=new jt;transitionAbortWithErrorSubject=new jt;configLoader=oe(tb);environmentInjector=oe(pn);destroyRef=oe(li);urlSerializer=oe(xf);rootContexts=oe(ra);location=oe(Ks);inputBindingEnabled=oe(Ef,{optional:!0})!==null;titleStrategy=oe(eb);options=oe(bf,{optional:!0})||{};paramsInheritanceStrategy=this.options.paramsInheritanceStrategy||EN;urlHandlingStrategy=oe(tv);createViewTransition=oe(ib,{optional:!0});navigationErrorHandler=oe(rb,{optional:!0});routerResourcesFeature=oe(JM,{optional:!0});navigationId=0;get hasRequestedNavigation(){return this.navigationId!==0}transitions;afterPreactivation=()=>Qe(void 0);rootComponentType=null;destroyed=!1;constructor(){let t=r=>this.events.next(new Hy(r)),i=r=>this.events.next(new Vy(r));this.configLoader.onLoadEndListener=i,this.configLoader.onLoadStartListener=t,this.destroyRef.onDestroy(()=>{this.destroyed=!0})}complete(){this.destroyed=!0,this.transitions?.complete()}handleNavigationRequest(t){let i=++this.navigationId;Kr(()=>{this.transitions?.next(rt(he({},t),{extractedUrl:this.urlHandlingStrategy.extract(t.rawUrl),targetSnapshot:null,targetRouterState:null,guards:{canActivateChecks:[],canDeactivateChecks:[]},guardsResult:null,id:i,routesRecognizeHandler:{},beforeActivateHandler:{}}))})}setupNavigations(t){return this.transitions=new fn(null),this.transitions.pipe(ur(i=>i!==null),Gn(i=>{let r=!0,o=!1,s=new AbortController,a=()=>!o&&this.currentTransition?.id===i.id;return Qe(i).pipe(Gn(c=>{if(this.navigationId>i.id)return this.cancelNavigationTransition(i,"",wn.SupersededByNewNavigation),hn;this.currentTransition=i;let l=this.lastSuccessfulNavigation();this.currentNavigation.set({id:c.id,initialUrl:c.rawUrl,extractedUrl:c.extractedUrl,targetBrowserUrl:typeof c.extras.browserUrl=="string"?this.urlSerializer.parse(c.extras.browserUrl):c.extras.browserUrl,trigger:c.source,extras:c.extras,previousNavigation:l?rt(he({},l),{previousNavigation:null}):null,abort:()=>s.abort(),routesRecognizeHandler:c.routesRecognizeHandler,beforeActivateHandler:c.beforeActivateHandler});let u=!t.navigated||this.isUpdatingInternalState()||this.isUpdatedBrowserUrl(),d=c.extras.onSameUrlNavigation??t.onSameUrlNavigation;if(!u&&d!=="reload")return this.events.next(new eo(c.id,this.urlSerializer.serialize(c.rawUrl),"",yf.IgnoredSameUrlNavigation)),c.resolve(!1),hn;if(this.urlHandlingStrategy.shouldProcessUrl(c.rawUrl))return Qe(c).pipe(Gn(f=>(this.events.next(new oa(f.id,this.urlSerializer.serialize(f.extractedUrl),f.source,f.restoredState)),f.id!==this.navigationId?hn:Promise.resolve(f))),pP(this.environmentInjector,this.configLoader,this.rootComponentType,t.config,this.urlSerializer,this.paramsInheritanceStrategy,s.signal),ai(f=>{i.targetSnapshot=f.targetSnapshot,i.urlAfterRedirects=f.urlAfterRedirects,this.currentNavigation.update(h=>(h.finalUrl=f.urlAfterRedirects,h)),this.events.next(new Jc)}),Gn(f=>Wt(i.routesRecognizeHandler.deferredHandle??Qe(void 0)).pipe(kt(()=>f))),ai(()=>{let f=new vf(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);this.events.next(f)}));if(u&&this.urlHandlingStrategy.shouldProcessUrl(c.currentRawUrl)){let{id:f,extractedUrl:h,source:g,restoredState:_,extras:p}=c,m=new oa(f,this.urlSerializer.serialize(h),g,_);this.events.next(m);let S=PM(this.rootComponentType,this.environmentInjector).snapshot;return this.currentTransition=i=rt(he({},c),{targetSnapshot:S,urlAfterRedirects:h,extras:rt(he({},p),{skipLocationChange:!1,replaceUrl:!1})}),this.currentNavigation.update(I=>(I.finalUrl=h,I)),Qe(i)}else return this.events.next(new eo(c.id,this.urlSerializer.serialize(c.extractedUrl),"",yf.IgnoredByUrlHandlingStrategy)),c.resolve(!1),hn}),kt(c=>{let l=new Fy(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);return this.events.next(l),this.currentTransition=i=rt(he({},c),{guards:AN(c.targetSnapshot,c.currentSnapshot,this.rootContexts)}),i}),HN(c=>this.events.next(c)),Gn(c=>{if(i.guardsResult=c.guardsResult,c.guardsResult&&typeof c.guardsResult!="boolean")throw Yc(this.urlSerializer,c.guardsResult);let l=new ky(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot,!!c.guardsResult);if(this.events.next(l),!a())return hn;if(!c.guardsResult)return this.cancelNavigationTransition(c,"",wn.GuardRejected),hn;if(c.guards.canActivateChecks.length===0)return Qe(c);let u=new Uy(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);if(this.events.next(u),!a())return hn;let d=!1;return Qe(c).pipe(mP(this.paramsInheritanceStrategy),ai({next:()=>{d=!0;let f=new By(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects),c.targetSnapshot);this.events.next(f)},complete:()=>{d||this.cancelNavigationTransition(c,"",wn.NoDataFromResolver)}}))}),Gn(c=>{let{newlyCreatedRoutes:l,state:u}=wN(t.routeReuseStrategy,c.targetSnapshot,c.currentRouterState);return this.currentTransition=i=c=rt(he({},c),{targetRouterState:u,newlyCreatedRoutes:l}),this.currentNavigation.update(d=>(d.targetRouterState=u,d)),Qe(c)}),Gn(c=>{let l=Qe(c).pipe(ZN(this.configLoader));if(!this.routerResourcesFeature)return l;let u=Qe(c).pipe(this.routerResourcesFeature.setupAndRunResources(s.signal));return Cu([l,u]).pipe(kt(()=>c))}),QM(()=>this.afterPreactivation()),Gn(()=>{let{currentSnapshot:c,targetSnapshot:l}=i,u=this.createViewTransition?.(this.environmentInjector,c.root,l.root,i.hasUAVisualTransition);return u?Wt(u).pipe(kt(()=>i)):Qe(i)}),Hr(1),Gn(c=>{r=!1,this.events.next(new aa);let l=i.beforeActivateHandler.deferredHandle;return l?Wt(l.then(()=>c)):Qe(c)}),ai(c=>{new $y(t.routeReuseStrategy,i.targetRouterState,i.currentRouterState,l=>this.events.next(l),this.inputBindingEnabled).activate(this.rootContexts),c.newlyCreatedRoutes?.clear(),a()&&(sb(c.targetRouterState),o=!0,this.currentNavigation.update(l=>(l.abort=EP,l)),this.lastSuccessfulNavigation.set(Kr(this.currentNavigation)),this.events.next(new Qr(c.id,this.urlSerializer.serialize(c.extractedUrl),this.urlSerializer.serialize(c.urlAfterRedirects))),this.titleStrategy?.updateTitle(c.targetRouterState.snapshot),c.resolve(!0))}),sc(GM(s.signal).pipe(ur(()=>!o&&r),ai(()=>{this.cancelNavigationTransition(i,s.signal.reason+"",wn.Aborted)}))),ai({complete:()=>{o=!0}}),sc(this.transitionAbortWithErrorSubject.pipe(ai(c=>{throw c}))),jp(()=>{s.abort(),o||this.cancelNavigationTransition(i,"",wn.SupersededByNewNavigation),this.currentTransition?.id===i.id&&(this.currentNavigation.set(null),this.currentTransition=null)}),ws(c=>{if(o=!0,mM(i),this.destroyed||this.environmentInjector.destroyed)return i.resolve(!1),hn;if(c instanceof to&&(c=Yc(this.urlSerializer,c)),VM(c))this.events.next(new Pi(i.id,this.urlSerializer.serialize(i.extractedUrl),c.message,c.cancellationCode)),IN(c)?this.events.next(new ca(c.url,c.navigationBehaviorOptions)):i.resolve(!1);else{let l=new sa(i.id,this.urlSerializer.serialize(i.extractedUrl),c,i.targetSnapshot??void 0);try{let u=mn(this.environmentInjector,()=>this.navigationErrorHandler?.(l));if(u instanceof to){let{message:d,cancellationCode:f}=Yc(this.urlSerializer,u);this.events.next(new Pi(i.id,this.urlSerializer.serialize(i.extractedUrl),d,f)),this.events.next(new ca(u.redirectTo,u.navigationBehaviorOptions))}else throw this.events.next(l),c}catch(u){this.options.resolveNavigationPromiseOnError?i.resolve(!1):i.reject(u)}}return hn}))}))}cancelNavigationTransition(t,i,r){if(mM(t),!this.destroyed&&!this.environmentInjector.destroyed){let o=new Pi(t.id,this.urlSerializer.serialize(t.extractedUrl),i,r);this.events.next(o)}t.resolve(!1)}isUpdatingInternalState(){return this.currentTransition?.extractedUrl.toString()!==this.currentTransition?.currentUrlTree.toString()}isUpdatedBrowserUrl(){let t=this.urlHandlingStrategy.extract(this.urlSerializer.parse(this.location.path(!0))),i=Kr(this.currentNavigation),r=i?.targetBrowserUrl??i?.extractedUrl;return t.toString()!==r?.toString()&&!i?.extras.skipLocationChange}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();function MP(n){return n!==qc}function mM(n){for(let e of n.newlyCreatedRoutes??[])e._localInjector?.destroy(),e._localInjector=void 0;sb(n.targetRouterState)}function sb(n){if(!n)return;let e=t=>{t.value.pending?.set(!1),t.children.forEach(e)};e(n._root)}var ab=new Fe("");var bP=(()=>{class n{static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:()=>oe(wP)})}return n})(),Ky=class{shouldDetach(e){return!1}store(e,t){}shouldAttach(e){return!1}retrieve(e){return null}shouldReuseRoute(e,t){return e.routeConfig===t.routeConfig}shouldDestroyInjector(e){return!0}},wP=(()=>{class n extends Ky{static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})(),nv=(()=>{class n{urlSerializer=oe(xf);options=oe(bf,{optional:!0})||{};canceledNavigationResolution=this.options.canceledNavigationResolution||"replace";location=oe(Ks);urlHandlingStrategy=oe(tv);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";currentUrlTree=new Oi;getCurrentUrlTree(){return this.currentUrlTree}rawUrlTree=this.currentUrlTree;getRawUrlTree(){return this.rawUrlTree}createBrowserPath({finalUrl:t,initialUrl:i,targetBrowserUrl:r}){let o=t!==void 0?this.urlHandlingStrategy.merge(t,i):i,s=r??o;return s instanceof Oi?this.urlSerializer.serialize(s):s}routerUrlState(t){return t?.targetBrowserUrl===void 0||t?.finalUrl===void 0?{}:{\u0275routerUrl:this.urlSerializer.serialize(t.finalUrl)}}commitTransition({targetRouterState:t,finalUrl:i,initialUrl:r}){i&&t?(this.currentUrlTree=i,this.rawUrlTree=this.urlHandlingStrategy.merge(i,r),this.routerState=t):this.rawUrlTree=r}routerState=PM(null,oe(pn));getRouterState(){return this.routerState}_stateMemento=this.createStateMemento();get stateMemento(){return this._stateMemento}updateStateMemento(){this._stateMemento=this.createStateMemento()}createStateMemento(){return{rawUrlTree:this.rawUrlTree,currentUrlTree:this.currentUrlTree,routerState:this.routerState}}restoredState(){return this.location.getState()}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:()=>oe(TP)})}return n})(),TP=(()=>{class n extends nv{currentPageId=0;lastSuccessfulId=-1;get browserPageId(){return this.canceledNavigationResolution!=="computed"?this.currentPageId:this.restoredState()?.\u0275routerPageId??this.currentPageId}registerNonRouterCurrentEntryChangeListener(t){return this.location.subscribe(i=>{i.type==="popstate"&&setTimeout(()=>{t(i.url,i.state,"popstate",{replaceUrl:!0},i.hasUAVisualTransition)})})}handleRouterEvent(t,i){t instanceof oa?this.updateStateMemento():t instanceof eo?this.commitTransition(i):t instanceof vf?this.urlUpdateStrategy==="eager"&&(i.extras.skipLocationChange||this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof aa?(this.commitTransition(i),this.urlUpdateStrategy==="deferred"&&!i.extras.skipLocationChange&&this.setBrowserUrl(this.createBrowserPath(i),i)):t instanceof Pi?UM(t)?t.code===wn.Redirect&&this.routerState===i.targetRouterState&&this.resetInternalState(i):this.restoreHistory(i):t instanceof sa?this.restoreHistory(i,!0):t instanceof Qr&&(this.lastSuccessfulId=t.id,this.currentPageId=this.browserPageId)}setBrowserUrl(t,i){let{extras:r,id:o}=i,{replaceUrl:s,state:a}=r;if(this.location.isCurrentPathEqualTo(t)||s){let c=this.browserPageId,l=he(he({},a),this.generateNgRouterState(o,c,i));this.location.replaceState(t,"",l)}else{let c=he(he({},a),this.generateNgRouterState(o,this.browserPageId+1,i));this.location.go(t,"",c)}}restoreHistory(t,i=!1){if(this.canceledNavigationResolution==="computed"){let r=this.browserPageId,o=this.currentPageId-r;o!==0&&this.lastSuccessfulId!==-1?this.location.historyGo(o):this.getCurrentUrlTree()===t.finalUrl&&o===0&&(this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}else this.canceledNavigationResolution==="replace"&&(i&&this.resetInternalState(t),this.resetUrlToCurrentUrlTree())}resetInternalState({finalUrl:t}){this.routerState=this.stateMemento.routerState,this.currentUrlTree=this.stateMemento.currentUrlTree,this.rawUrlTree=this.urlHandlingStrategy.merge(this.currentUrlTree,t??this.rawUrlTree)}resetUrlToCurrentUrlTree(){this.location.replaceState(this.urlSerializer.serialize(this.getRawUrlTree()),"",this.generateNgRouterState(this.lastSuccessfulId,this.currentPageId))}generateNgRouterState(t,i,r){return this.canceledNavigationResolution==="computed"?he({navigationId:t,\u0275routerPageId:i},this.routerUrlState(r)):he({navigationId:t},this.routerUrlState(r))}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();function cb(n,e){n.events.pipe(ur(t=>t instanceof Qr||t instanceof Pi||t instanceof sa||t instanceof eo),kt(t=>t instanceof Qr||t instanceof eo?0:(t instanceof Pi?t.code===wn.Redirect||t.code===wn.SupersededByNewNavigation:!1)?2:1),ur(t=>t!==2),Hr(1)).subscribe(()=>{e()})}var iv=(()=>{class n{get currentUrlTree(){return this.stateManager.getCurrentUrlTree()}get rawUrlTree(){return this.stateManager.getRawUrlTree()}disposed=!1;nonRouterCurrentEntryChangeSubscription;console=oe(Kg);stateManager=oe(nv);options=oe(bf,{optional:!0})||{};pendingTasks=oe(Yr);urlUpdateStrategy=this.options.urlUpdateStrategy||"deferred";navigationTransitions=oe(ob);urlSerializer=oe(xf);location=oe(Ks);urlHandlingStrategy=oe(tv);injector=oe(pn);_events=new jt;get events(){return this._events}get routerState(){return this.stateManager.getRouterState()}navigated=!1;routeReuseStrategy=oe(bP);injectorCleanup=oe(ab,{optional:!0});onSameUrlNavigation=this.options.onSameUrlNavigation||"ignore";config=oe(wf,{optional:!0})?.flat()??[];componentInputBindingEnabled=!!oe(Ef,{optional:!0});currentNavigation=this.navigationTransitions.currentNavigation.asReadonly();constructor(){this.resetConfig(this.config),this.subscribeToNavigationEvents(),this.eventsSubscription.add(this.navigationTransitions.setupNavigations(this).subscribe({error:()=>{}}))}eventsSubscription=new dn;subscribeToNavigationEvents(){let t=this.navigationTransitions.events.subscribe(i=>{try{let r=this.navigationTransitions.currentTransition,o=Kr(this.navigationTransitions.currentNavigation);if(r!==null&&o!==null){if(this.stateManager.handleRouterEvent(i,o),i instanceof Pi&&i.code!==wn.Redirect&&i.code!==wn.SupersededByNewNavigation)this.navigated=!0;else if(i instanceof Qr)this.navigated=!0,this.injectorCleanup?.(this.routeReuseStrategy,this.routerState,this.config);else if(i instanceof ca){let s=i.navigationBehaviorOptions,a=this.urlHandlingStrategy.merge(i.url,r.currentRawUrl),c=he({scroll:r.extras.scroll,focusReset:r.extras.focusReset,browserUrl:r.extras.browserUrl,info:r.extras.info,skipLocationChange:r.extras.skipLocationChange,replaceUrl:r.extras.replaceUrl||this.urlUpdateStrategy==="eager"||MP(r.source)},s);this.scheduleNavigation(a,qc,null,c,r.hasUAVisualTransition,{resolve:r.resolve,reject:r.reject,promise:r.promise})}}bN(i)&&this._events.next(i)}catch(r){this.navigationTransitions.transitionAbortWithErrorSubject.next(r)}});this.eventsSubscription.add(t)}resetRootComponentType(t){this.routerState.root.component=t,this.navigationTransitions.rootComponentType=t}initialNavigation(){this.setUpLocationChangeListener(),this.navigationTransitions.hasRequestedNavigation||this.navigateToSyncWithBrowser(this.location.path(!0),qc,this.stateManager.restoredState(),{replaceUrl:!0})}setUpLocationChangeListener(){this.nonRouterCurrentEntryChangeSubscription??=this.stateManager.registerNonRouterCurrentEntryChangeListener((t,i,r,o,s)=>{this.navigateToSyncWithBrowser(t,r,i,o,s)})}navigateToSyncWithBrowser(t,i,r,o,s){let a=r?.navigationId?r:null,c=r?.\u0275routerUrl??t;if(r?.\u0275routerUrl&&(o=rt(he({},o),{browserUrl:t})),r){let u=he({},r);delete u.navigationId,delete u.\u0275routerPageId,delete u.\u0275routerUrl,Object.keys(u).length!==0&&(o.state=u)}let l=this.parseUrl(c);this.scheduleNavigation(l,i,a,o,s).catch(u=>{this.disposed||this.injector.get(Xi)(u)})}get url(){return this.serializeUrl(this.currentUrlTree)}getCurrentNavigation(){return Kr(this.navigationTransitions.currentNavigation)}get lastSuccessfulNavigation(){return this.navigationTransitions.lastSuccessfulNavigation}resetConfig(t){this.config=t.map(Qy),this.navigated=!1}ngOnDestroy(){this.dispose()}dispose(){this._events.unsubscribe(),this.navigationTransitions.complete(),this.nonRouterCurrentEntryChangeSubscription?.unsubscribe(),this.nonRouterCurrentEntryChangeSubscription=void 0,this.disposed=!0,this.eventsSubscription.unsubscribe()}createUrlTree(t,i={}){let{relativeTo:r,queryParams:o,fragment:s,queryParamsHandling:a,preserveFragment:c}=i,l=c?this.currentUrlTree.fragment:s,u=null;switch(a??this.options.defaultQueryParamsHandling){case"merge":u=he(he({},this.currentUrlTree.queryParams),o);break;case"preserve":u=this.currentUrlTree.queryParams;break;default:u=o||null}let d;try{let f=r?r.snapshot:this.routerState.snapshot.root;d=IM(f)}catch{(typeof t[0]!="string"||t[0][0]!=="/")&&(t=[]),d=this.currentUrlTree.root}return AM(d,t,u,l??null,this.urlSerializer)}navigateByUrl(t,i={skipLocationChange:!1}){let r=ia(t)?t:this.parseUrl(t),o=this.urlHandlingStrategy.merge(r,this.rawUrlTree);return this.scheduleNavigation(o,qc,null,i)}navigate(t,i={skipLocationChange:!1}){return CP(t),this.navigateByUrl(this.createUrlTree(t,i),i)}serializeUrl(t){return this.urlSerializer.serialize(t)}parseUrl(t){try{return this.urlSerializer.parse(t)}catch{return this.console.warn(uc(4018,!1)),this.urlSerializer.parse("/")}}isActive(t,i){let r;if(i===!0?r=he({},_M):i===!1?r=he({},uf):r=he(he({},uf),i),ia(t))return cM(this.currentUrlTree,t,r);let o=this.parseUrl(t);return cM(this.currentUrlTree,o,r)}scheduleNavigation(t,i,r,o,s,a){if(this.disposed)return Promise.resolve(!1);let c,l,u;a?(c=a.resolve,l=a.reject,u=a.promise):u=new Promise((f,h)=>{c=f,l=h});let d=this.pendingTasks.add();return cb(this,()=>{queueMicrotask(()=>this.pendingTasks.remove(d))}),this.navigationTransitions.handleNavigationRequest({source:i,restoredState:r,currentUrlTree:this.currentUrlTree,currentRawUrl:this.currentUrlTree,rawUrl:t,extras:o,hasUAVisualTransition:s,resolve:c,reject:l,promise:u,currentSnapshot:this.routerState.snapshot,currentRouterState:this.routerState}),u.catch(Promise.reject.bind(Promise))}static \u0275fac=function(i){return new(i||n)};static \u0275prov=on({token:n,factory:n.\u0275fac})}return n})();function CP(n){for(let e=0;e<n.length;e++)if(n[e]==null)throw new Ne(4008,!1)}var IP=new Fe("");function rv(n,...e){return Vr([{provide:wf,multi:!0,useValue:n},{provide:ns,useFactory:AP},{provide:Gd,multi:!0,useFactory:RP},e.map(t=>t.\u0275providers)])}function AP(){return oe(iv).routerState.root}function RP(){let n=oe(ci);return e=>{let t=n.get($s);if(e!==t.components[0])return;let i=n.get(iv),r=n.get(DP);n.get(NP)===1&&i.initialNavigation(),n.get(PP,null,{optional:!0})?.setUpPreloading(),n.get(IP,null,{optional:!0})?.init(),i.resetRootComponentType(t.componentTypes[0]),r.closed||(r.next(),r.complete(),r.unsubscribe())}}var DP=new Fe("",{factory:()=>new jt}),NP=new Fe("",{factory:()=>1});var PP=new Fe("");var lb=[];var ub={providers:[jm(),iy(),rv(lb)]};var Hb=0,Ov=1,Vb=2;var ls=1,zb=2,Va=3,go=0,xn=1,si=2,us=0,za=1,Lv=2,Fv=3,kv=4,Gb=5;var ds=100,jb=101,Wb=102,$b=103,qb=104,Yb=200,Xb=201,Zb=202,Kb=203,Uv=204,Bv=205,Jb=206,Qb=207,ew=208,tw=209,nw=210,iw=211,rw=212,ow=213,sw=214,Jf=0,Qf=1,eh=2,Ca=3,th=4,nh=5,ih=6,rh=7,wh=0,aw=1,cw=2,sr=0,Hv=1,Vv=2,zv=3,Ll=4,Gv=5,jv=6,Wv=7;var $v=300,fs=301,Ga=302,Th=303,Ch=304,Ia=1e3,nr=1001,oh=1002,cn=1003,lw=1004;var Fl=1005;var Fn=1006,Ih=1007;var Or=1008;var Xn=1009,qv=1010,Yv=1011,ja=1012,Ah=1013,Vi=1014,xi=1015,zi=1016,Rh=1017,Dh=1018,hs=1020,Xv=35902,Zv=35899,Kv=1021,Jv=1022,Gi=1023,Dr=1026,Lr=1027,Nh=1028,Ph=1029,yo=1030,Oh=1031;var Lh=1033,kl=33776,Ul=33777,Bl=33778,Hl=33779,Fh=35840,kh=35841,Uh=35842,Bh=35843,Hh=36196,Vh=37492,zh=37496,Gh=37488,jh=37489,Vl=37490,Wh=37491,$h=37808,qh=37809,Yh=37810,Xh=37811,Zh=37812,Kh=37813,Jh=37814,Qh=37815,ep=37816,tp=37817,np=37818,ip=37819,rp=37820,op=37821,sp=36492,ap=36494,cp=36495,lp=36283,up=36284,zl=36285,dp=36286;var fl=2300,sh=2301,Xf=2302,wv=2303,Tv=2400,Cv=2401,Iv=2402;var uw=3200;var Gl=0,dw=1,Fr="",an="srgb",hl="srgb-linear",pl="linear",xt="srgb";var Zf=7680;var fw=519,hw=512,pw=513,mw=514,Qv=515,gw=516,yw=517,e0=518,t0=519,vw=35044;var n0="300 es",yi=2e3,Aa=2001;function LP(n){for(let e=n.length-1;e>=0;--e)if(n[e]>=65535)return!0;return!1}function FP(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}function Ra(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function _w(){let n=Ra("canvas");return n.style.display="block",n}var db={},Da=null;function i0(...n){let e="THREE."+n.shift();Da?Da("log",e,...n):console.log(e,...n)}function xw(n){let e=n[0];if(typeof e=="string"&&e.startsWith("TSL:")){let t=n[1];t&&t.isStackTrace?n[0]+=" "+t.getLocation():n[1]='Stack trace not available. Enable "THREE.Node.captureStackTrace" to capture stack traces.'}return n}function ke(...n){n=xw(n);let e="THREE."+n.shift();if(Da)Da("warn",e,...n);else{let t=n[0];t&&t.isStackTrace?console.warn(t.getError(e)):console.warn(e,...n)}}function He(...n){n=xw(n);let e="THREE."+n.shift();if(Da)Da("error",e,...n);else{let t=n[0];t&&t.isStackTrace?console.error(t.getError(e)):console.error(e,...n)}}function ll(...n){let e=n.join(" ");e in db||(db[e]=!0,ke(...n))}function Sw(n,e,t){return new Promise(function(i,r){function o(){switch(n.clientWaitSync(e,n.SYNC_FLUSH_COMMANDS_BIT,0)){case n.WAIT_FAILED:r();break;case n.TIMEOUT_EXPIRED:setTimeout(o,t);break;default:i()}}setTimeout(o,t)})}var Ew={[Jf]:Jf,[eh]:ih,[th]:th,[Ca]:nh,[Qf]:Qf,[ih]:eh,[rh]:rh,[nh]:Ca},ir=class{addEventListener(e,t){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[e]===void 0&&(i[e]=[]),i[e].indexOf(t)===-1&&i[e].push(t)}hasEventListener(e,t){let i=this._listeners;return i===void 0?!1:i[e]!==void 0&&i[e].indexOf(t)!==-1}removeEventListener(e,t){let i=this._listeners;if(i===void 0)return;let r=i[e];if(r!==void 0){let o=r.indexOf(t);o!==-1&&r.splice(o,1)}}dispatchEvent(e){let t=this._listeners;if(t===void 0)return;let i=t[e.type];if(i!==void 0){e.target=this;let r=i.slice(0);for(let o=0,s=r.length;o<s;o++)r[o].call(this,e);e.target=null}}},Tn=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"],fb=1234567,ul=Math.PI/180,Na=180/Math.PI;function Wa(){let n=Math.random()*4294967295|0,e=Math.random()*4294967295|0,t=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(Tn[n&255]+Tn[n>>8&255]+Tn[n>>16&255]+Tn[n>>24&255]+"-"+Tn[e&255]+Tn[e>>8&255]+"-"+Tn[e>>16&15|64]+Tn[e>>24&255]+"-"+Tn[t&63|128]+Tn[t>>8&255]+"-"+Tn[t>>16&255]+Tn[t>>24&255]+Tn[i&255]+Tn[i>>8&255]+Tn[i>>16&255]+Tn[i>>24&255]).toLowerCase()}function at(n,e,t){return Math.max(e,Math.min(t,n))}function r0(n,e){return(n%e+e)%e}function kP(n,e,t,i,r){return i+(n-e)*(r-i)/(t-e)}function UP(n,e,t){return n!==e?(t-n)/(e-n):0}function dl(n,e,t){return(1-t)*n+t*e}function BP(n,e,t,i){return dl(n,e,1-Math.exp(-t*i))}function HP(n,e=1){return e-Math.abs(r0(n,e*2)-e)}function VP(n,e,t){return n<=e?0:n>=t?1:(n=(n-e)/(t-e),n*n*(3-2*n))}function zP(n,e,t){return n<=e?0:n>=t?1:(n=(n-e)/(t-e),n*n*n*(n*(n*6-15)+10))}function GP(n,e){return n+Math.floor(Math.random()*(e-n+1))}function jP(n,e){return n+Math.random()*(e-n)}function WP(n){return n*(.5-Math.random())}function $P(n){n!==void 0&&(fb=n);let e=fb+=1831565813;return e=Math.imul(e^e>>>15,e|1),e^=e+Math.imul(e^e>>>7,e|61),((e^e>>>14)>>>0)/4294967296}function qP(n){return n*ul}function YP(n){return n*Na}function XP(n){return n>0&&Number.isInteger(n)&&2**Math.round(Math.log2(n))===n}function ZP(n){return Math.pow(2,Math.ceil(Math.log(n)/Math.LN2))}function o0(n){return Math.pow(2,Math.floor(Math.log(n)/Math.LN2))}function KP(n,e,t,i,r){let o=Math.cos,s=Math.sin,a=o(t/2),c=s(t/2),l=o((e+i)/2),u=s((e+i)/2),d=o((e-i)/2),f=s((e-i)/2),h=o((i-e)/2),g=s((i-e)/2);switch(r){case"XYX":n.set(a*u,c*d,c*f,a*l);break;case"YZY":n.set(c*f,a*u,c*d,a*l);break;case"ZXZ":n.set(c*d,c*f,a*u,a*l);break;case"XZX":n.set(a*u,c*g,c*h,a*l);break;case"YXY":n.set(c*h,a*u,c*g,a*l);break;case"ZYZ":n.set(c*g,c*h,a*u,a*l);break;default:ke("MathUtils: .setQuaternionFromProperEuler() encountered an unknown order: "+r)}}function s0(n){switch(n.constructor){case Uint32Array:return 4294967295;case Uint16Array:return 65535;case Uint8Array:case Uint8ClampedArray:return 255;case Int32Array:return 2147483647;case Int16Array:return 32767;case Int8Array:return 127;default:return}}function Mw(n,e){if(e.constructor===Float32Array)return n;let t=s0(e);if(t===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.max(n/t,-1)}function bw(n,e){if(e.constructor===Float32Array)return n;let t=s0(e);if(t===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.round(n*t)}var a0={DEG2RAD:ul,RAD2DEG:Na,generateUUID:Wa,clamp:at,euclideanModulo:r0,mapLinear:kP,inverseLerp:UP,lerp:dl,damp:BP,pingpong:HP,smoothstep:VP,smootherstep:zP,randInt:GP,randFloat:jP,randFloatSpread:WP,seededRandom:$P,degToRad:qP,radToDeg:YP,isPowerOfTwo:XP,ceilPowerOfTwo:ZP,floorPowerOfTwo:o0,setQuaternionFromProperEuler:KP,normalize:bw,denormalize:Mw},et=class{static{this.prototype.isVector2=!0}constructor(e=0,t=0){this.x=e,this.y=t}get width(){return this.x}set width(e){this.x=e}get height(){return this.y}set height(e){this.y=e}set(e,t){return this.x=e,this.y=t,this}setScalar(e){return this.x=e,this.y=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;default:throw new Error("THREE.Vector2: index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;default:throw new Error("THREE.Vector2: index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y)}copy(e){return this.x=e.x,this.y=e.y,this}add(e){return this.x+=e.x,this.y+=e.y,this}addScalar(e){return this.x+=e,this.y+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this}subScalar(e){return this.x-=e,this.y-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this}multiply(e){return this.x*=e.x,this.y*=e.y,this}multiplyScalar(e){return this.x*=e,this.y*=e,this}divide(e){return this.x/=e.x,this.y/=e.y,this}divideScalar(e){return this.multiplyScalar(1/e)}applyMatrix3(e){let t=this.x,i=this.y,r=e.elements;return this.x=r[0]*t+r[3]*i+r[6],this.y=r[1]*t+r[4]*i+r[7],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this}clamp(e,t){return this.x=at(this.x,e.x,t.x),this.y=at(this.y,e.y,t.y),this}clampScalar(e,t){return this.x=at(this.x,e,t),this.y=at(this.y,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(at(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(e){return this.x*e.x+this.y*e.y}cross(e){return this.x*e.y-this.y*e.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(at(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y;return t*t+i*i}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this}equals(e){return e.x===this.x&&e.y===this.y}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this}rotateAround(e,t){let i=Math.cos(t),r=Math.sin(t),o=this.x-e.x,s=this.y-e.y;return this.x=o*i-s*r+e.x,this.y=o*r+s*i+e.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}},$n=class{constructor(e=0,t=0,i=0,r=1){this.isQuaternion=!0,this._x=e,this._y=t,this._z=i,this._w=r}static slerpFlat(e,t,i,r,o,s,a){let c=i[r+0],l=i[r+1],u=i[r+2],d=i[r+3],f=o[s+0],h=o[s+1],g=o[s+2],_=o[s+3];if(d!==_||c!==f||l!==h||u!==g){let p=c*f+l*h+u*g+d*_;p<0&&(f=-f,h=-h,g=-g,_=-_,p=-p);let m=1-a;if(p<.9995){let S=Math.acos(p),I=Math.sin(S);m=Math.sin(m*S)/I,a=Math.sin(a*S)/I,c=c*m+f*a,l=l*m+h*a,u=u*m+g*a,d=d*m+_*a}else{c=c*m+f*a,l=l*m+h*a,u=u*m+g*a,d=d*m+_*a;let S=1/Math.sqrt(c*c+l*l+u*u+d*d);c*=S,l*=S,u*=S,d*=S}}e[t]=c,e[t+1]=l,e[t+2]=u,e[t+3]=d}static multiplyQuaternionsFlat(e,t,i,r,o,s){let a=i[r],c=i[r+1],l=i[r+2],u=i[r+3],d=o[s],f=o[s+1],h=o[s+2],g=o[s+3];return e[t]=a*g+u*d+c*h-l*f,e[t+1]=c*g+u*f+l*d-a*h,e[t+2]=l*g+u*h+a*f-c*d,e[t+3]=u*g-a*d-c*f-l*h,e}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get w(){return this._w}set w(e){this._w=e,this._onChangeCallback()}set(e,t,i,r){return this._x=e,this._y=t,this._z=i,this._w=r,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(e){return this._x=e.x,this._y=e.y,this._z=e.z,this._w=e.w,this._onChangeCallback(),this}setFromEuler(e,t=!0){let i=e._x,r=e._y,o=e._z,s=e._order,a=Math.cos,c=Math.sin,l=a(i/2),u=a(r/2),d=a(o/2),f=c(i/2),h=c(r/2),g=c(o/2);switch(s){case"XYZ":this._x=f*u*d+l*h*g,this._y=l*h*d-f*u*g,this._z=l*u*g+f*h*d,this._w=l*u*d-f*h*g;break;case"YXZ":this._x=f*u*d+l*h*g,this._y=l*h*d-f*u*g,this._z=l*u*g-f*h*d,this._w=l*u*d+f*h*g;break;case"ZXY":this._x=f*u*d-l*h*g,this._y=l*h*d+f*u*g,this._z=l*u*g+f*h*d,this._w=l*u*d-f*h*g;break;case"ZYX":this._x=f*u*d-l*h*g,this._y=l*h*d+f*u*g,this._z=l*u*g-f*h*d,this._w=l*u*d+f*h*g;break;case"YZX":this._x=f*u*d+l*h*g,this._y=l*h*d+f*u*g,this._z=l*u*g-f*h*d,this._w=l*u*d-f*h*g;break;case"XZY":this._x=f*u*d-l*h*g,this._y=l*h*d-f*u*g,this._z=l*u*g+f*h*d,this._w=l*u*d+f*h*g;break;default:ke("Quaternion: .setFromEuler() encountered an unknown order: "+s)}return t===!0&&this._onChangeCallback(),this}setFromAxisAngle(e,t){let i=t/2,r=Math.sin(i);return this._x=e.x*r,this._y=e.y*r,this._z=e.z*r,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(e){let t=e.elements,i=t[0],r=t[4],o=t[8],s=t[1],a=t[5],c=t[9],l=t[2],u=t[6],d=t[10],f=i+a+d;if(f>0){let h=.5/Math.sqrt(f+1);this._w=.25/h,this._x=(u-c)*h,this._y=(o-l)*h,this._z=(s-r)*h}else if(i>a&&i>d){let h=2*Math.sqrt(1+i-a-d);this._w=(u-c)/h,this._x=.25*h,this._y=(r+s)/h,this._z=(o+l)/h}else if(a>d){let h=2*Math.sqrt(1+a-i-d);this._w=(o-l)/h,this._x=(r+s)/h,this._y=.25*h,this._z=(c+u)/h}else{let h=2*Math.sqrt(1+d-i-a);this._w=(s-r)/h,this._x=(o+l)/h,this._y=(c+u)/h,this._z=.25*h}return this._onChangeCallback(),this}setFromUnitVectors(e,t){let i=e.dot(t)+1;return i<1e-8?(i=0,Math.abs(e.x)>Math.abs(e.z)?(this._x=-e.y,this._y=e.x,this._z=0,this._w=i):(this._x=0,this._y=-e.z,this._z=e.y,this._w=i)):(this._x=e.y*t.z-e.z*t.y,this._y=e.z*t.x-e.x*t.z,this._z=e.x*t.y-e.y*t.x,this._w=i),this.normalize()}angleTo(e){return 2*Math.acos(Math.abs(at(this.dot(e),-1,1)))}rotateTowards(e,t){let i=this.angleTo(e);if(i===0)return this;let r=Math.min(1,t/i);return this.slerp(e,r),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(e){return this._x*e._x+this._y*e._y+this._z*e._z+this._w*e._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let e=this.length();return e===0?(this._x=0,this._y=0,this._z=0,this._w=1):(e=1/e,this._x=this._x*e,this._y=this._y*e,this._z=this._z*e,this._w=this._w*e),this._onChangeCallback(),this}multiply(e){return this.multiplyQuaternions(this,e)}premultiply(e){return this.multiplyQuaternions(e,this)}multiplyQuaternions(e,t){let i=e._x,r=e._y,o=e._z,s=e._w,a=t._x,c=t._y,l=t._z,u=t._w;return this._x=i*u+s*a+r*l-o*c,this._y=r*u+s*c+o*a-i*l,this._z=o*u+s*l+i*c-r*a,this._w=s*u-i*a-r*c-o*l,this._onChangeCallback(),this}slerp(e,t){let i=e._x,r=e._y,o=e._z,s=e._w,a=this.dot(e);a<0&&(i=-i,r=-r,o=-o,s=-s,a=-a);let c=1-t;if(a<.9995){let l=Math.acos(a),u=Math.sin(l);c=Math.sin(c*l)/u,t=Math.sin(t*l)/u,this._x=this._x*c+i*t,this._y=this._y*c+r*t,this._z=this._z*c+o*t,this._w=this._w*c+s*t,this._onChangeCallback()}else this._x=this._x*c+i*t,this._y=this._y*c+r*t,this._z=this._z*c+o*t,this._w=this._w*c+s*t,this.normalize();return this}slerpQuaternions(e,t,i){return this.copy(e).slerp(t,i)}random(){let e=2*Math.PI*Math.random(),t=2*Math.PI*Math.random(),i=Math.random(),r=Math.sqrt(1-i),o=Math.sqrt(i);return this.set(r*Math.sin(e),r*Math.cos(e),o*Math.sin(t),o*Math.cos(t))}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._w===this._w}fromArray(e,t=0){return this._x=e[t],this._y=e[t+1],this._z=e[t+2],this._w=e[t+3],this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._w,e}fromBufferAttribute(e,t){return this._x=e.getX(t),this._y=e.getY(t),this._z=e.getZ(t),this._w=e.getW(t),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},F=class{static{this.prototype.isVector3=!0}constructor(e=0,t=0,i=0){this.x=e,this.y=t,this.z=i}set(e,t,i){return i===void 0&&(i=this.z),this.x=e,this.y=t,this.z=i,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;default:throw new Error("THREE.Vector3: index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("THREE.Vector3: index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this}multiplyVectors(e,t){return this.x=e.x*t.x,this.y=e.y*t.y,this.z=e.z*t.z,this}applyEuler(e){return this.applyQuaternion(hb.setFromEuler(e))}applyAxisAngle(e,t){return this.applyQuaternion(hb.setFromAxisAngle(e,t))}applyMatrix3(e){let t=this.x,i=this.y,r=this.z,o=e.elements;return this.x=o[0]*t+o[3]*i+o[6]*r,this.y=o[1]*t+o[4]*i+o[7]*r,this.z=o[2]*t+o[5]*i+o[8]*r,this}applyNormalMatrix(e){return this.applyMatrix3(e).normalize()}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,o=e.elements,s=1/(o[3]*t+o[7]*i+o[11]*r+o[15]);return this.x=(o[0]*t+o[4]*i+o[8]*r+o[12])*s,this.y=(o[1]*t+o[5]*i+o[9]*r+o[13])*s,this.z=(o[2]*t+o[6]*i+o[10]*r+o[14])*s,this}applyQuaternion(e){let t=this.x,i=this.y,r=this.z,o=e.x,s=e.y,a=e.z,c=e.w,l=2*(s*r-a*i),u=2*(a*t-o*r),d=2*(o*i-s*t);return this.x=t+c*l+s*d-a*u,this.y=i+c*u+a*l-o*d,this.z=r+c*d+o*u-s*l,this}project(e){return this.applyMatrix4(e.matrixWorldInverse).applyMatrix4(e.projectionMatrix)}unproject(e){return this.applyMatrix4(e.projectionMatrixInverse).applyMatrix4(e.matrixWorld)}transformDirection(e){let t=this.x,i=this.y,r=this.z,o=e.elements;return this.x=o[0]*t+o[4]*i+o[8]*r,this.y=o[1]*t+o[5]*i+o[9]*r,this.z=o[2]*t+o[6]*i+o[10]*r,this.normalize()}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this}divideScalar(e){return this.multiplyScalar(1/e)}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this}clamp(e,t){return this.x=at(this.x,e.x,t.x),this.y=at(this.y,e.y,t.y),this.z=at(this.z,e.z,t.z),this}clampScalar(e,t){return this.x=at(this.x,e,t),this.y=at(this.y,e,t),this.z=at(this.z,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(at(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this}cross(e){return this.crossVectors(this,e)}crossVectors(e,t){let i=e.x,r=e.y,o=e.z,s=t.x,a=t.y,c=t.z;return this.x=r*c-o*a,this.y=o*s-i*c,this.z=i*a-r*s,this}projectOnVector(e){let t=e.lengthSq();if(t===0)return this.set(0,0,0);let i=e.dot(this)/t;return this.copy(e).multiplyScalar(i)}projectOnPlane(e){return ov.copy(this).projectOnVector(e),this.sub(ov)}reflect(e){return this.sub(ov.copy(e).multiplyScalar(2*this.dot(e)))}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(at(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y,r=this.z-e.z;return t*t+i*i+r*r}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)+Math.abs(this.z-e.z)}setFromSpherical(e){return this.setFromSphericalCoords(e.radius,e.phi,e.theta)}setFromSphericalCoords(e,t,i){let r=Math.sin(t)*e;return this.x=r*Math.sin(i),this.y=Math.cos(t)*e,this.z=r*Math.cos(i),this}setFromCylindrical(e){return this.setFromCylindricalCoords(e.radius,e.theta,e.y)}setFromCylindricalCoords(e,t,i){return this.x=e*Math.sin(t),this.y=i,this.z=e*Math.cos(t),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this}setFromMatrixScale(e){let t=this.setFromMatrixColumn(e,0).length(),i=this.setFromMatrixColumn(e,1).length(),r=this.setFromMatrixColumn(e,2).length();return this.x=t,this.y=i,this.z=r,this}setFromMatrixColumn(e,t){return this.fromArray(e.elements,t*4)}setFromMatrix3Column(e,t){return this.fromArray(e.elements,t*3)}setFromEuler(e){return this.x=e._x,this.y=e._y,this.z=e._z,this}setFromColor(e){return this.x=e.r,this.y=e.g,this.z=e.b,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let e=Math.random()*Math.PI*2,t=Math.random()*2-1,i=Math.sqrt(1-t*t);return this.x=i*Math.cos(e),this.y=t,this.z=i*Math.sin(e),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}},ov=new F,hb=new $n,Ve=class{static{this.prototype.isMatrix3=!0}constructor(e,t,i,r,o,s,a,c,l){this.elements=[1,0,0,0,1,0,0,0,1],e!==void 0&&this.set(e,t,i,r,o,s,a,c,l)}set(e,t,i,r,o,s,a,c,l){let u=this.elements;return u[0]=e,u[1]=r,u[2]=a,u[3]=t,u[4]=o,u[5]=c,u[6]=i,u[7]=s,u[8]=l,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],this}extractBasis(e,t,i){return e.setFromMatrix3Column(this,0),t.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(e){let t=e.elements;return this.set(t[0],t[4],t[8],t[1],t[5],t[9],t[2],t[6],t[10]),this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,o=this.elements,s=i[0],a=i[3],c=i[6],l=i[1],u=i[4],d=i[7],f=i[2],h=i[5],g=i[8],_=r[0],p=r[3],m=r[6],S=r[1],I=r[4],w=r[7],A=r[2],C=r[5],y=r[8];return o[0]=s*_+a*S+c*A,o[3]=s*p+a*I+c*C,o[6]=s*m+a*w+c*y,o[1]=l*_+u*S+d*A,o[4]=l*p+u*I+d*C,o[7]=l*m+u*w+d*y,o[2]=f*_+h*S+g*A,o[5]=f*p+h*I+g*C,o[8]=f*m+h*w+g*y,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[3]*=e,t[6]*=e,t[1]*=e,t[4]*=e,t[7]*=e,t[2]*=e,t[5]*=e,t[8]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[1],r=e[2],o=e[3],s=e[4],a=e[5],c=e[6],l=e[7],u=e[8];return t*s*u-t*a*l-i*o*u+i*a*c+r*o*l-r*s*c}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],o=e[3],s=e[4],a=e[5],c=e[6],l=e[7],u=e[8],d=u*s-a*l,f=a*c-u*o,h=l*o-s*c,g=t*d+i*f+r*h;if(g===0)return this.set(0,0,0,0,0,0,0,0,0);let _=1/g;return e[0]=d*_,e[1]=(r*l-u*i)*_,e[2]=(a*i-r*s)*_,e[3]=f*_,e[4]=(u*t-r*c)*_,e[5]=(r*o-a*t)*_,e[6]=h*_,e[7]=(i*c-l*t)*_,e[8]=(s*t-i*o)*_,this}transpose(){let e,t=this.elements;return e=t[1],t[1]=t[3],t[3]=e,e=t[2],t[2]=t[6],t[6]=e,e=t[5],t[5]=t[7],t[7]=e,this}getNormalMatrix(e){return this.setFromMatrix4(e).invert().transpose()}transposeIntoArray(e){let t=this.elements;return e[0]=t[0],e[1]=t[3],e[2]=t[6],e[3]=t[1],e[4]=t[4],e[5]=t[7],e[6]=t[2],e[7]=t[5],e[8]=t[8],this}setUvTransform(e,t,i,r,o,s,a){let c=Math.cos(o),l=Math.sin(o);return this.set(i*c,i*l,-i*(c*s+l*a)+s+e,-r*l,r*c,-r*(-l*s+c*a)+a+t,0,0,1),this}scale(e,t){return ll("Matrix3: .scale() is deprecated. Use .makeScale() instead."),this.premultiply(sv.makeScale(e,t)),this}rotate(e){return ll("Matrix3: .rotate() is deprecated. Use .makeRotation() instead."),this.premultiply(sv.makeRotation(-e)),this}translate(e,t){return ll("Matrix3: .translate() is deprecated. Use .makeTranslation() instead."),this.premultiply(sv.makeTranslation(e,t)),this}makeTranslation(e,t){return e.isVector2?this.set(1,0,e.x,0,1,e.y,0,0,1):this.set(1,0,e,0,1,t,0,0,1),this}makeRotation(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,i,t,0,0,0,1),this}makeScale(e,t){return this.set(e,0,0,0,t,0,0,0,1),this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<9;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<9;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e}clone(){return new this.constructor().fromArray(this.elements)}},sv=new Ve,pb=new Ve().set(.4123908,.3575843,.1804808,.212639,.7151687,.0721923,.0193308,.1191948,.9505322),mb=new Ve().set(3.2409699,-1.5373832,-.4986108,-.9692436,1.8759675,.0415551,.0556301,-.203977,1.0569715);function JP(){let n={enabled:!0,workingColorSpace:hl,spaces:{},convert:function(r,o,s){return this.enabled===!1||o===s||!o||!s||(this.spaces[o].transfer===xt&&(r.r=Rr(r.r),r.g=Rr(r.g),r.b=Rr(r.b)),this.spaces[o].primaries!==this.spaces[s].primaries&&(r.applyMatrix3(this.spaces[o].toXYZ),r.applyMatrix3(this.spaces[s].fromXYZ)),this.spaces[s].transfer===xt&&(r.r=Ta(r.r),r.g=Ta(r.g),r.b=Ta(r.b))),r},workingToColorSpace:function(r,o){return this.convert(r,this.workingColorSpace,o)},colorSpaceToWorking:function(r,o){return this.convert(r,o,this.workingColorSpace)},getPrimaries:function(r){return this.spaces[r].primaries},getTransfer:function(r){return r===Fr?pl:this.spaces[r].transfer},getToneMappingMode:function(r){return this.spaces[r].outputColorSpaceConfig.toneMappingMode||"standard"},getLuminanceCoefficients:function(r,o=this.workingColorSpace){return r.fromArray(this.spaces[o].luminanceCoefficients)},define:function(r){Object.assign(this.spaces,r)},_getMatrix:function(r,o,s){return r.copy(this.spaces[s].fromXYZ).multiply(this.spaces[o].toXYZ)},_getDrawingBufferColorSpace:function(r){return this.spaces[r].outputColorSpaceConfig.drawingBufferColorSpace},_getUnpackColorSpace:function(r=this.workingColorSpace){return this.spaces[r].workingColorSpaceConfig.unpackColorSpace}},e=[.64,.33,.3,.6,.15,.06],t=[.2126,.7152,.0722],i=[.3127,.329];return n.define({[hl]:{primaries:e,whitePoint:i,transfer:pl,toXYZ:pb,fromXYZ:mb,luminanceCoefficients:t,workingColorSpaceConfig:{unpackColorSpace:an},outputColorSpaceConfig:{drawingBufferColorSpace:an}},[an]:{primaries:e,whitePoint:i,transfer:xt,toXYZ:pb,fromXYZ:mb,luminanceCoefficients:t,outputColorSpaceConfig:{drawingBufferColorSpace:an}}}),n}var st=JP();function Rr(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function Ta(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var da,ah=class{static getDataURL(e,t="image/png"){if(/^data:/i.test(e.src)||typeof HTMLCanvasElement>"u")return e.src;let i;if(e instanceof HTMLCanvasElement)i=e;else{da===void 0&&(da=Ra("canvas")),da.width=e.width,da.height=e.height;let r=da.getContext("2d");e instanceof ImageData?r.putImageData(e,0,0):r.drawImage(e,0,0,e.width,e.height),i=da}return i.toDataURL(t)}static sRGBToLinear(e){if(typeof HTMLImageElement<"u"&&e instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&e instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&e instanceof ImageBitmap){let t=Ra("canvas");t.width=e.width,t.height=e.height;let i=t.getContext("2d");i.drawImage(e,0,0,e.width,e.height);let r=i.getImageData(0,0,e.width,e.height),o=r.data;for(let s=0;s<o.length;s++)o[s]=Rr(o[s]/255)*255;return i.putImageData(r,0,0),t}else if(e.data){let t=e.data.slice(0);for(let i=0;i<t.length;i++)t instanceof Uint8Array||t instanceof Uint8ClampedArray?t[i]=Math.floor(Rr(t[i]/255)*255):t[i]=Rr(t[i]);return{data:t,width:e.width,height:e.height}}else return ke("ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),e}},QP=0,Pa=class{constructor(e=null){this.isTextureSource=!0,Object.defineProperty(this,"id",{value:QP++}),this.uuid=Wa(),this.data=e,this.dataReady=!0,this.version=0}getSize(e){let t=this.data;return typeof HTMLVideoElement<"u"&&t instanceof HTMLVideoElement?e.set(t.videoWidth,t.videoHeight,0):typeof VideoFrame<"u"&&t instanceof VideoFrame?e.set(t.displayWidth,t.displayHeight,0):t!==null?e.set(t.width||0,t.height||0,t.depth||0):e.set(0,0,0),e}set needsUpdate(e){e===!0&&this.version++}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.images[this.uuid]!==void 0)return e.images[this.uuid];let i={uuid:this.uuid,url:""},r=this.data;if(r!==null){let o;if(Array.isArray(r)){o=[];for(let s=0,a=r.length;s<a;s++)r[s].isDataTexture?o.push(av(r[s].image)):o.push(av(r[s]))}else o=av(r);i.url=o}return t||(e.images[this.uuid]=i),i}};function av(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?ah.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(ke("Texture: Unable to serialize Texture."),{})}var eO=0,cv=new F,ln=class n extends ir{constructor(e=n.DEFAULT_IMAGE,t=n.DEFAULT_MAPPING,i=nr,r=nr,o=Fn,s=Or,a=Gi,c=Xn,l=n.DEFAULT_ANISOTROPY,u=Fr){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:eO++}),this.uuid=Wa(),this.name="",this.source=new Pa(e),this.mipmaps=[],this.mapping=t,this.channel=0,this.wrapS=i,this.wrapT=r,this.magFilter=o,this.minFilter=s,this.anisotropy=l,this.format=a,this.internalFormat=null,this.type=c,this.offset=new et(0,0),this.repeat=new et(1,1),this.center=new et(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new Ve,this.generateMipmaps=!0,this.mipmapsAutoUpdate=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,this.colorSpace=u,this.userData={},this.updateRanges=[],this.version=0,this.onUpdate=null,this.renderTarget=null,this.isRenderTargetTexture=!1,this.isArrayTexture=!!(e&&e.depth&&e.depth>1),this.pmremVersion=0,this.isPMREMTexture=!1,this.normalized=!1}get width(){return this.source.getSize(cv).x}get height(){return this.source.getSize(cv).y}get depth(){return this.source.getSize(cv).z}get image(){return this.source.data}set image(e){this.source.data=e}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}addUpdateRange(e,t){this.updateRanges.push({start:e,count:t})}clearUpdateRanges(){this.updateRanges.length=0}clone(){return new this.constructor().copy(this)}copy(e){return this.name=e.name,this.source=e.source,this.mipmaps=e.mipmaps.slice(0),this.mapping=e.mapping,this.channel=e.channel,this.wrapS=e.wrapS,this.wrapT=e.wrapT,this.magFilter=e.magFilter,this.minFilter=e.minFilter,this.anisotropy=e.anisotropy,this.format=e.format,this.internalFormat=e.internalFormat,this.type=e.type,this.normalized=e.normalized,this.offset.copy(e.offset),this.repeat.copy(e.repeat),this.center.copy(e.center),this.rotation=e.rotation,this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrix.copy(e.matrix),this.generateMipmaps=e.generateMipmaps,this.mipmapsAutoUpdate=e.mipmapsAutoUpdate,this.premultiplyAlpha=e.premultiplyAlpha,this.flipY=e.flipY,this.unpackAlignment=e.unpackAlignment,this.colorSpace=e.colorSpace,this.renderTarget=e.renderTarget,this.isRenderTargetTexture=e.isRenderTargetTexture,this.isPMREMTexture=e.isPMREMTexture,this.isArrayTexture=e.isArrayTexture,this.userData=JSON.parse(JSON.stringify(e.userData)),this.needsUpdate=!0,this}setValues(e){for(let t in e){let i=e[t];if(i===void 0){ke(`Texture.setValues(): parameter '${t}' has value of undefined.`);continue}let r=this[t];if(r===void 0){ke(`Texture.setValues(): property '${t}' does not exist.`);continue}r&&i&&r.isVector2&&i.isVector2||r&&i&&r.isVector3&&i.isVector3||r&&i&&r.isMatrix3&&i.isMatrix3?r.copy(i):this[t]=i}}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.textures[this.uuid]!==void 0)return e.textures[this.uuid];let i={metadata:{version:4.7,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(e).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,normalized:this.normalized,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,mipmapsAutoUpdate:this.mipmapsAutoUpdate,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(i.userData=this.userData),t||(e.textures[this.uuid]=i),i}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(e){if(this.mapping!==$v)return e;if(e.applyMatrix3(this.matrix),e.x<0||e.x>1)switch(this.wrapS){case Ia:e.x=e.x-Math.floor(e.x);break;case nr:e.x=e.x<0?0:1;break;case oh:Math.abs(Math.floor(e.x)%2)===1?e.x=Math.ceil(e.x)-e.x:e.x=e.x-Math.floor(e.x);break}if(e.y<0||e.y>1)switch(this.wrapT){case Ia:e.y=e.y-Math.floor(e.y);break;case nr:e.y=e.y<0?0:1;break;case oh:Math.abs(Math.floor(e.y)%2)===1?e.y=Math.ceil(e.y)-e.y:e.y=e.y-Math.floor(e.y);break}return this.flipY&&(e.y=1-e.y),e}set needsUpdate(e){e===!0&&(this.version++,this.source.needsUpdate=!0)}set needsPMREMUpdate(e){e===!0&&this.pmremVersion++}};ln.DEFAULT_IMAGE=null;ln.DEFAULT_MAPPING=$v;ln.DEFAULT_ANISOTROPY=1;var Lt=class{static{this.prototype.isVector4=!0}constructor(e=0,t=0,i=0,r=1){this.x=e,this.y=t,this.z=i,this.w=r}get width(){return this.z}set width(e){this.z=e}get height(){return this.w}set height(e){this.w=e}set(e,t,i,r){return this.x=e,this.y=t,this.z=i,this.w=r,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this.w=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setW(e){return this.w=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;case 3:this.w=t;break;default:throw new Error("THREE.Vector4: index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("THREE.Vector4: index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this.w=e.w!==void 0?e.w:1,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this.w+=e.w,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this.w+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this.w=e.w+t.w,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this.w+=e.w*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this.w-=e.w,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this.w-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this.w=e.w-t.w,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this.w*=e.w,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this.w*=e,this}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,o=this.w,s=e.elements;return this.x=s[0]*t+s[4]*i+s[8]*r+s[12]*o,this.y=s[1]*t+s[5]*i+s[9]*r+s[13]*o,this.z=s[2]*t+s[6]*i+s[10]*r+s[14]*o,this.w=s[3]*t+s[7]*i+s[11]*r+s[15]*o,this}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this.w/=e.w,this}divideScalar(e){return this.multiplyScalar(1/e)}setAxisAngleFromQuaternion(e){this.w=2*Math.acos(e.w);let t=Math.sqrt(1-e.w*e.w);return t<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=e.x/t,this.y=e.y/t,this.z=e.z/t),this}setAxisAngleFromRotationMatrix(e){let t,i,r,o,c=e.elements,l=c[0],u=c[4],d=c[8],f=c[1],h=c[5],g=c[9],_=c[2],p=c[6],m=c[10];if(Math.abs(u-f)<.01&&Math.abs(d-_)<.01&&Math.abs(g-p)<.01){if(Math.abs(u+f)<.1&&Math.abs(d+_)<.1&&Math.abs(g+p)<.1&&Math.abs(l+h+m-3)<.1)return this.set(1,0,0,0),this;t=Math.PI;let I=(l+1)/2,w=(h+1)/2,A=(m+1)/2,C=(u+f)/4,y=(d+_)/4,E=(g+p)/4;return I>w&&I>A?I<.01?(i=0,r=.707106781,o=.707106781):(i=Math.sqrt(I),r=C/i,o=y/i):w>A?w<.01?(i=.707106781,r=0,o=.707106781):(r=Math.sqrt(w),i=C/r,o=E/r):A<.01?(i=.707106781,r=.707106781,o=0):(o=Math.sqrt(A),i=y/o,r=E/o),this.set(i,r,o,t),this}let S=Math.sqrt((p-g)*(p-g)+(d-_)*(d-_)+(f-u)*(f-u));return Math.abs(S)<.001&&(S=1),this.x=(p-g)/S,this.y=(d-_)/S,this.z=(f-u)/S,this.w=Math.acos((l+h+m-1)/2),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this.w=t[15],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this.w=Math.min(this.w,e.w),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this.w=Math.max(this.w,e.w),this}clamp(e,t){return this.x=at(this.x,e.x,t.x),this.y=at(this.y,e.y,t.y),this.z=at(this.z,e.z,t.z),this.w=at(this.w,e.w,t.w),this}clampScalar(e,t){return this.x=at(this.x,e,t),this.y=at(this.y,e,t),this.z=at(this.z,e,t),this.w=at(this.w,e,t),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(at(i,e,t))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z+this.w*e.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this.w+=(e.w-this.w)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this.w=e.w+(t.w-e.w)*i,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z&&e.w===this.w}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this.w=e[t+3],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e[t+3]=this.w,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this.w=e.getW(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}},ch=class extends ir{constructor(e=1,t=1,i={}){super(),i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:Fn,depthBuffer:!0,stencilBuffer:!1,resolveColorBuffer:!0,resolveDepthBuffer:!0,resolveStencilBuffer:!0,storeMultisampledColorBuffer:!0,storeMultisampledDepthBuffer:!0,storeMultisampledStencilBuffer:!0,depthTexture:null,samples:0,count:1,depth:1,multiview:!1,useArrayDepthTexture:!1},i),this.isRenderTarget=!0,this.width=e,this.height=t,this.depth=i.depth,this.scissor=new Lt(0,0,e,t),this.scissorTest=!1,this.viewport=new Lt(0,0,e,t),this.textures=[];let r=i.count;for(let o=0;o<r;o++)this.textures[o]=new ln({width:e,height:t,depth:i.depth}),this.textures[o].isRenderTargetTexture=!0,this.textures[o].renderTarget=this;this._setTextureOptions(i),this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.resolveColorBuffer=i.resolveColorBuffer,this.resolveDepthBuffer=i.resolveDepthBuffer,this.resolveStencilBuffer=i.resolveStencilBuffer,this.storeMultisampledColorBuffer=i.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=i.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=i.storeMultisampledStencilBuffer,this._depthTexture=null,this.depthTexture=i.depthTexture,this.samples=i.samples,this.multiview=i.multiview,this.useArrayDepthTexture=i.useArrayDepthTexture}_setTextureOptions(e={}){let t={minFilter:Fn,generateMipmaps:!1,flipY:!1,internalFormat:null};e.mapping!==void 0&&(t.mapping=e.mapping),e.wrapS!==void 0&&(t.wrapS=e.wrapS),e.wrapT!==void 0&&(t.wrapT=e.wrapT),e.wrapR!==void 0&&(t.wrapR=e.wrapR),e.magFilter!==void 0&&(t.magFilter=e.magFilter),e.minFilter!==void 0&&(t.minFilter=e.minFilter),e.format!==void 0&&(t.format=e.format),e.type!==void 0&&(t.type=e.type),e.anisotropy!==void 0&&(t.anisotropy=e.anisotropy),e.colorSpace!==void 0&&(t.colorSpace=e.colorSpace),e.flipY!==void 0&&(t.flipY=e.flipY),e.generateMipmaps!==void 0&&(t.generateMipmaps=e.generateMipmaps),e.mipmapsAutoUpdate!==void 0&&(t.mipmapsAutoUpdate=e.mipmapsAutoUpdate),e.internalFormat!==void 0&&(t.internalFormat=e.internalFormat);for(let i=0;i<this.textures.length;i++)this.textures[i].setValues(t)}get texture(){return this.textures[0]}set texture(e){this.textures[0]=e}set depthTexture(e){this._depthTexture!==null&&this._depthTexture.renderTarget===this&&(this._depthTexture.renderTarget=null),e!==null&&e.renderTarget===null&&(e.renderTarget=this),this._depthTexture=e}get depthTexture(){return this._depthTexture}setSize(e,t,i=1){if(this.width!==e||this.height!==t||this.depth!==i){this.width=e,this.height=t,this.depth=i;for(let r=0,o=this.textures.length;r<o;r++)this.textures[r].image.width=e,this.textures[r].image.height=t,this.textures[r].image.depth=i,this.textures[r].isData3DTexture!==!0&&(this.textures[r].isArrayTexture=this.textures[r].image.depth>1);this.dispose()}this.viewport.set(0,0,e,t),this.scissor.set(0,0,e,t)}clone(){return new this.constructor().copy(this)}copy(e){this.width=e.width,this.height=e.height,this.depth=e.depth,this.scissor.copy(e.scissor),this.scissorTest=e.scissorTest,this.viewport.copy(e.viewport),this.textures.length=0;for(let t=0,i=e.textures.length;t<i;t++){this.textures[t]=e.textures[t].clone(),this.textures[t].isRenderTargetTexture=!0,this.textures[t].renderTarget=this;let r=Object.assign({},e.textures[t].image);this.textures[t].source=new Pa(r)}if(this.depthBuffer=e.depthBuffer,this.stencilBuffer=e.stencilBuffer,this.resolveColorBuffer=e.resolveColorBuffer,this.resolveDepthBuffer=e.resolveDepthBuffer,this.resolveStencilBuffer=e.resolveStencilBuffer,this.storeMultisampledColorBuffer=e.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=e.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=e.storeMultisampledStencilBuffer,e.depthTexture!==null)if(e.depthTexture.renderTarget===e){let t=e.depthTexture.clone();t.renderTarget=null,this.depthTexture=t}else this.depthTexture=e.depthTexture;else this.depthTexture=null;return this.samples=e.samples,this.multiview=e.multiview,this.useArrayDepthTexture=e.useArrayDepthTexture,this}dispose(){this.dispatchEvent({type:"dispose"})}},ni=class extends ch{constructor(e=1,t=1,i={}){super(e,t,i),this.isWebGLRenderTarget=!0}},ml=class extends ln{constructor(e=null,t=1,i=1,r=1){super(null),this.isDataArrayTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=cn,this.minFilter=cn,this.wrapR=nr,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1,this.layerUpdates=new Set}copy(e){return super.copy(e),this.wrapR=e.wrapR,this}addLayerUpdate(e){this.layerUpdates.add(e)}clearLayerUpdates(){this.layerUpdates.clear()}};var lh=class extends ln{constructor(e=null,t=1,i=1,r=1){super(null),this.isData3DTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=cn,this.minFilter=cn,this.wrapR=nr,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}copy(e){return super.copy(e),this.wrapR=e.wrapR,this}};var wt=class n{static{this.prototype.isMatrix4=!0}constructor(e,t,i,r,o,s,a,c,l,u,d,f,h,g,_,p){this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],e!==void 0&&this.set(e,t,i,r,o,s,a,c,l,u,d,f,h,g,_,p)}set(e,t,i,r,o,s,a,c,l,u,d,f,h,g,_,p){let m=this.elements;return m[0]=e,m[4]=t,m[8]=i,m[12]=r,m[1]=o,m[5]=s,m[9]=a,m[13]=c,m[2]=l,m[6]=u,m[10]=d,m[14]=f,m[3]=h,m[7]=g,m[11]=_,m[15]=p,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new n().fromArray(this.elements)}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],t[9]=i[9],t[10]=i[10],t[11]=i[11],t[12]=i[12],t[13]=i[13],t[14]=i[14],t[15]=i[15],this}copyPosition(e){let t=this.elements,i=e.elements;return t[12]=i[12],t[13]=i[13],t[14]=i[14],this}setFromMatrix3(e){let t=e.elements;return this.set(t[0],t[3],t[6],0,t[1],t[4],t[7],0,t[2],t[5],t[8],0,0,0,0,1),this}extractBasis(e,t,i){return this.determinantAffine()===0?(e.set(1,0,0),t.set(0,1,0),i.set(0,0,1),this):(e.setFromMatrixColumn(this,0),t.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this)}makeBasis(e,t,i){return this.set(e.x,t.x,i.x,0,e.y,t.y,i.y,0,e.z,t.z,i.z,0,0,0,0,1),this}extractRotation(e){if(e.determinantAffine()===0)return this.identity();let t=this.elements,i=e.elements,r=1/fa.setFromMatrixColumn(e,0).length(),o=1/fa.setFromMatrixColumn(e,1).length(),s=1/fa.setFromMatrixColumn(e,2).length();return t[0]=i[0]*r,t[1]=i[1]*r,t[2]=i[2]*r,t[3]=0,t[4]=i[4]*o,t[5]=i[5]*o,t[6]=i[6]*o,t[7]=0,t[8]=i[8]*s,t[9]=i[9]*s,t[10]=i[10]*s,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromEuler(e){let t=this.elements,i=e.x,r=e.y,o=e.z,s=Math.cos(i),a=Math.sin(i),c=Math.cos(r),l=Math.sin(r),u=Math.cos(o),d=Math.sin(o);if(e.order==="XYZ"){let f=s*u,h=s*d,g=a*u,_=a*d;t[0]=c*u,t[4]=-c*d,t[8]=l,t[1]=h+g*l,t[5]=f-_*l,t[9]=-a*c,t[2]=_-f*l,t[6]=g+h*l,t[10]=s*c}else if(e.order==="YXZ"){let f=c*u,h=c*d,g=l*u,_=l*d;t[0]=f+_*a,t[4]=g*a-h,t[8]=s*l,t[1]=s*d,t[5]=s*u,t[9]=-a,t[2]=h*a-g,t[6]=_+f*a,t[10]=s*c}else if(e.order==="ZXY"){let f=c*u,h=c*d,g=l*u,_=l*d;t[0]=f-_*a,t[4]=-s*d,t[8]=g+h*a,t[1]=h+g*a,t[5]=s*u,t[9]=_-f*a,t[2]=-s*l,t[6]=a,t[10]=s*c}else if(e.order==="ZYX"){let f=s*u,h=s*d,g=a*u,_=a*d;t[0]=c*u,t[4]=g*l-h,t[8]=f*l+_,t[1]=c*d,t[5]=_*l+f,t[9]=h*l-g,t[2]=-l,t[6]=a*c,t[10]=s*c}else if(e.order==="YZX"){let f=s*c,h=s*l,g=a*c,_=a*l;t[0]=c*u,t[4]=_-f*d,t[8]=g*d+h,t[1]=d,t[5]=s*u,t[9]=-a*u,t[2]=-l*u,t[6]=h*d+g,t[10]=f-_*d}else if(e.order==="XZY"){let f=s*c,h=s*l,g=a*c,_=a*l;t[0]=c*u,t[4]=-d,t[8]=l*u,t[1]=f*d+_,t[5]=s*u,t[9]=h*d-g,t[2]=g*d-h,t[6]=a*u,t[10]=_*d+f}return t[3]=0,t[7]=0,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromQuaternion(e){return this.compose(tO,e,nO)}lookAt(e,t,i){let r=this.elements;return Qn.subVectors(e,t),Qn.lengthSq()===0&&(Qn.z=1),Qn.normalize(),no.crossVectors(i,Qn),no.lengthSq()===0&&(Math.abs(i.z)===1?Qn.x+=1e-4:Qn.z+=1e-4,Qn.normalize(),no.crossVectors(i,Qn)),no.normalize(),Tf.crossVectors(Qn,no),r[0]=no.x,r[4]=Tf.x,r[8]=Qn.x,r[1]=no.y,r[5]=Tf.y,r[9]=Qn.y,r[2]=no.z,r[6]=Tf.z,r[10]=Qn.z,this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,o=this.elements,s=i[0],a=i[4],c=i[8],l=i[12],u=i[1],d=i[5],f=i[9],h=i[13],g=i[2],_=i[6],p=i[10],m=i[14],S=i[3],I=i[7],w=i[11],A=i[15],C=r[0],y=r[4],E=r[8],k=r[12],P=r[1],L=r[5],U=r[9],$=r[13],N=r[2],j=r[6],Z=r[10],G=r[14],se=r[3],q=r[7],T=r[11],b=r[15];return o[0]=s*C+a*P+c*N+l*se,o[4]=s*y+a*L+c*j+l*q,o[8]=s*E+a*U+c*Z+l*T,o[12]=s*k+a*$+c*G+l*b,o[1]=u*C+d*P+f*N+h*se,o[5]=u*y+d*L+f*j+h*q,o[9]=u*E+d*U+f*Z+h*T,o[13]=u*k+d*$+f*G+h*b,o[2]=g*C+_*P+p*N+m*se,o[6]=g*y+_*L+p*j+m*q,o[10]=g*E+_*U+p*Z+m*T,o[14]=g*k+_*$+p*G+m*b,o[3]=S*C+I*P+w*N+A*se,o[7]=S*y+I*L+w*j+A*q,o[11]=S*E+I*U+w*Z+A*T,o[15]=S*k+I*$+w*G+A*b,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[4]*=e,t[8]*=e,t[12]*=e,t[1]*=e,t[5]*=e,t[9]*=e,t[13]*=e,t[2]*=e,t[6]*=e,t[10]*=e,t[14]*=e,t[3]*=e,t[7]*=e,t[11]*=e,t[15]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[4],r=e[8],o=e[12],s=e[1],a=e[5],c=e[9],l=e[13],u=e[2],d=e[6],f=e[10],h=e[14],g=e[3],_=e[7],p=e[11],m=e[15],S=c*h-l*f,I=a*h-l*d,w=a*f-c*d,A=s*h-l*u,C=s*f-c*u,y=s*d-a*u;return t*(_*S-p*I+m*w)-i*(g*S-p*A+m*C)+r*(g*I-_*A+m*y)-o*(g*w-_*C+p*y)}determinantAffine(){let e=this.elements,t=e[0],i=e[4],r=e[8],o=e[1],s=e[5],a=e[9],c=e[2],l=e[6],u=e[10];return t*(s*u-a*l)-i*(o*u-a*c)+r*(o*l-s*c)}transpose(){let e=this.elements,t;return t=e[1],e[1]=e[4],e[4]=t,t=e[2],e[2]=e[8],e[8]=t,t=e[6],e[6]=e[9],e[9]=t,t=e[3],e[3]=e[12],e[12]=t,t=e[7],e[7]=e[13],e[13]=t,t=e[11],e[11]=e[14],e[14]=t,this}setPosition(e,t,i){let r=this.elements;return e.isVector3?(r[12]=e.x,r[13]=e.y,r[14]=e.z):(r[12]=e,r[13]=t,r[14]=i),this}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],o=e[3],s=e[4],a=e[5],c=e[6],l=e[7],u=e[8],d=e[9],f=e[10],h=e[11],g=e[12],_=e[13],p=e[14],m=e[15],S=t*a-i*s,I=t*c-r*s,w=t*l-o*s,A=i*c-r*a,C=i*l-o*a,y=r*l-o*c,E=u*_-d*g,k=u*p-f*g,P=u*m-h*g,L=d*p-f*_,U=d*m-h*_,$=f*m-h*p,N=S*$-I*U+w*L+A*P-C*k+y*E;if(N===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let j=1/N;return e[0]=(a*$-c*U+l*L)*j,e[1]=(r*U-i*$-o*L)*j,e[2]=(_*y-p*C+m*A)*j,e[3]=(f*C-d*y-h*A)*j,e[4]=(c*P-s*$-l*k)*j,e[5]=(t*$-r*P+o*k)*j,e[6]=(p*w-g*y-m*I)*j,e[7]=(u*y-f*w+h*I)*j,e[8]=(s*U-a*P+l*E)*j,e[9]=(i*P-t*U-o*E)*j,e[10]=(g*C-_*w+m*S)*j,e[11]=(d*w-u*C-h*S)*j,e[12]=(a*k-s*L-c*E)*j,e[13]=(t*L-i*k+r*E)*j,e[14]=(_*I-g*A-p*S)*j,e[15]=(u*A-d*I+f*S)*j,this}scale(e){let t=this.elements,i=e.x,r=e.y,o=e.z;return t[0]*=i,t[4]*=r,t[8]*=o,t[1]*=i,t[5]*=r,t[9]*=o,t[2]*=i,t[6]*=r,t[10]*=o,t[3]*=i,t[7]*=r,t[11]*=o,this}getMaxScaleOnAxis(){let e=this.elements,t=e[0]*e[0]+e[1]*e[1]+e[2]*e[2],i=e[4]*e[4]+e[5]*e[5]+e[6]*e[6],r=e[8]*e[8]+e[9]*e[9]+e[10]*e[10];return Math.sqrt(Math.max(t,i,r))}makeTranslation(e,t,i){return e.isVector3?this.set(1,0,0,e.x,0,1,0,e.y,0,0,1,e.z,0,0,0,1):this.set(1,0,0,e,0,1,0,t,0,0,1,i,0,0,0,1),this}makeRotationX(e){let t=Math.cos(e),i=Math.sin(e);return this.set(1,0,0,0,0,t,-i,0,0,i,t,0,0,0,0,1),this}makeRotationY(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,0,i,0,0,1,0,0,-i,0,t,0,0,0,0,1),this}makeRotationZ(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,0,i,t,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(e,t){let i=Math.cos(t),r=Math.sin(t),o=1-i,s=e.x,a=e.y,c=e.z,l=o*s,u=o*a;return this.set(l*s+i,l*a-r*c,l*c+r*a,0,l*a+r*c,u*a+i,u*c-r*s,0,l*c-r*a,u*c+r*s,o*c*c+i,0,0,0,0,1),this}makeScale(e,t,i){return this.set(e,0,0,0,0,t,0,0,0,0,i,0,0,0,0,1),this}makeShear(e,t,i,r,o,s){return this.set(1,i,o,0,e,1,s,0,t,r,1,0,0,0,0,1),this}compose(e,t,i){let r=this.elements,o=t._x,s=t._y,a=t._z,c=t._w,l=o+o,u=s+s,d=a+a,f=o*l,h=o*u,g=o*d,_=s*u,p=s*d,m=a*d,S=c*l,I=c*u,w=c*d,A=i.x,C=i.y,y=i.z;return r[0]=(1-(_+m))*A,r[1]=(h+w)*A,r[2]=(g-I)*A,r[3]=0,r[4]=(h-w)*C,r[5]=(1-(f+m))*C,r[6]=(p+S)*C,r[7]=0,r[8]=(g+I)*y,r[9]=(p-S)*y,r[10]=(1-(f+_))*y,r[11]=0,r[12]=e.x,r[13]=e.y,r[14]=e.z,r[15]=1,this}decompose(e,t,i){let r=this.elements;e.x=r[12],e.y=r[13],e.z=r[14];let o=this.determinantAffine();if(o===0)return i.set(1,1,1),t.identity(),this;let s=fa.set(r[0],r[1],r[2]).length(),a=fa.set(r[4],r[5],r[6]).length(),c=fa.set(r[8],r[9],r[10]).length();o<0&&(s=-s),Li.copy(this);let l=1/s,u=1/a,d=1/c;return Li.elements[0]*=l,Li.elements[1]*=l,Li.elements[2]*=l,Li.elements[4]*=u,Li.elements[5]*=u,Li.elements[6]*=u,Li.elements[8]*=d,Li.elements[9]*=d,Li.elements[10]*=d,t.setFromRotationMatrix(Li),i.x=s,i.y=a,i.z=c,this}makePerspective(e,t,i,r,o,s,a=yi,c=!1){let l=this.elements,u=2*o/(t-e),d=2*o/(i-r),f=(t+e)/(t-e),h=(i+r)/(i-r),g,_;if(c)g=o/(s-o),_=s*o/(s-o);else if(a===yi)g=-(s+o)/(s-o),_=-2*s*o/(s-o);else if(a===Aa)g=-s/(s-o),_=-s*o/(s-o);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return l[0]=u,l[4]=0,l[8]=f,l[12]=0,l[1]=0,l[5]=d,l[9]=h,l[13]=0,l[2]=0,l[6]=0,l[10]=g,l[14]=_,l[3]=0,l[7]=0,l[11]=-1,l[15]=0,this}makeOrthographic(e,t,i,r,o,s,a=yi,c=!1){let l=this.elements,u=2/(t-e),d=2/(i-r),f=-(t+e)/(t-e),h=-(i+r)/(i-r),g,_;if(c)g=1/(s-o),_=s/(s-o);else if(a===yi)g=-2/(s-o),_=-(s+o)/(s-o);else if(a===Aa)g=-1/(s-o),_=-o/(s-o);else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return l[0]=u,l[4]=0,l[8]=0,l[12]=f,l[1]=0,l[5]=d,l[9]=0,l[13]=h,l[2]=0,l[6]=0,l[10]=g,l[14]=_,l[3]=0,l[7]=0,l[11]=0,l[15]=1,this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<16;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<16;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e[t+9]=i[9],e[t+10]=i[10],e[t+11]=i[11],e[t+12]=i[12],e[t+13]=i[13],e[t+14]=i[14],e[t+15]=i[15],e}},fa=new F,Li=new wt,tO=new F(0,0,0),nO=new F(1,1,1),no=new F,Tf=new F,Qn=new F,gb=new wt,yb=new $n,vi=class n{constructor(e=0,t=0,i=0,r=n.DEFAULT_ORDER){this.isEuler=!0,this._x=e,this._y=t,this._z=i,this._order=r}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get order(){return this._order}set order(e){this._order=e,this._onChangeCallback()}set(e,t,i,r=this._order){return this._x=e,this._y=t,this._z=i,this._order=r,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(e){return this._x=e._x,this._y=e._y,this._z=e._z,this._order=e._order,this._onChangeCallback(),this}setFromRotationMatrix(e,t=this._order,i=!0){let r=e.elements,o=r[0],s=r[4],a=r[8],c=r[1],l=r[5],u=r[9],d=r[2],f=r[6],h=r[10];switch(t){case"XYZ":this._y=Math.asin(at(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(-u,h),this._z=Math.atan2(-s,o)):(this._x=Math.atan2(f,l),this._z=0);break;case"YXZ":this._x=Math.asin(-at(u,-1,1)),Math.abs(u)<.9999999?(this._y=Math.atan2(a,h),this._z=Math.atan2(c,l)):(this._y=Math.atan2(-d,o),this._z=0);break;case"ZXY":this._x=Math.asin(at(f,-1,1)),Math.abs(f)<.9999999?(this._y=Math.atan2(-d,h),this._z=Math.atan2(-s,l)):(this._y=0,this._z=Math.atan2(c,o));break;case"ZYX":this._y=Math.asin(-at(d,-1,1)),Math.abs(d)<.9999999?(this._x=Math.atan2(f,h),this._z=Math.atan2(c,o)):(this._x=0,this._z=Math.atan2(-s,l));break;case"YZX":this._z=Math.asin(at(c,-1,1)),Math.abs(c)<.9999999?(this._x=Math.atan2(-u,l),this._y=Math.atan2(-d,o)):(this._x=0,this._y=Math.atan2(a,h));break;case"XZY":this._z=Math.asin(-at(s,-1,1)),Math.abs(s)<.9999999?(this._x=Math.atan2(f,l),this._y=Math.atan2(a,o)):(this._x=Math.atan2(-u,h),this._y=0);break;default:ke("Euler: .setFromRotationMatrix() encountered an unknown order: "+t)}return this._order=t,i===!0&&this._onChangeCallback(),this}setFromQuaternion(e,t,i){return gb.makeRotationFromQuaternion(e),this.setFromRotationMatrix(gb,t,i)}setFromVector3(e,t=this._order){return this.set(e.x,e.y,e.z,t)}reorder(e){return yb.setFromEuler(this),this.setFromQuaternion(yb,e)}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._order===this._order}fromArray(e){return this._x=e[0],this._y=e[1],this._z=e[2],e[3]!==void 0&&(this._order=e[3]),this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._order,e}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}};vi.DEFAULT_ORDER="XYZ";var gl=class{constructor(){this.mask=1}set(e){this.mask=(1<<e|0)>>>0}enable(e){this.mask|=1<<e|0}enableAll(){this.mask=-1}toggle(e){this.mask^=1<<e|0}disable(e){this.mask&=~(1<<e|0)}disableAll(){this.mask=0}test(e){return(this.mask&e.mask)!==0}isEnabled(e){return(this.mask&(1<<e|0))!==0}},iO=0,vb=new F,ha=new $n,wr=new wt,Cf=new F,il=new F,rO=new F,oO=new $n,_b=new F(1,0,0),xb=new F(0,1,0),Sb=new F(0,0,1),Eb={type:"added"},sO={type:"removed"},pa={type:"childadded",child:null},lv={type:"childremoved",child:null},zt=class n extends ir{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:iO++}),this.uuid=Wa(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let e=new F,t=new vi,i=new $n,r=new F(1,1,1);function o(){i.setFromEuler(t,!1)}function s(){t.setFromQuaternion(i,void 0,!1)}t._onChange(o),i._onChange(s),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:e},rotation:{configurable:!0,enumerable:!0,value:t},quaternion:{configurable:!0,enumerable:!0,value:i},scale:{configurable:!0,enumerable:!0,value:r},modelViewMatrix:{value:new wt},normalMatrix:{value:new Ve}}),this.matrix=new wt,this.matrixWorld=new wt,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new gl,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.customDepthMaterial=void 0,this.customDistanceMaterial=void 0,this.static=!1,this.userData={},this.pivot=null}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(e){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(e),this.matrix.decompose(this.position,this.quaternion,this.scale),this.pivot!==null&&this.position.copy(this.pivot).applyMatrix4(this.matrix).sub(this.pivot)}applyQuaternion(e){return this.quaternion.premultiply(e),this}setRotationFromAxisAngle(e,t){this.quaternion.setFromAxisAngle(e,t)}setRotationFromEuler(e){this.quaternion.setFromEuler(e,!0)}setRotationFromMatrix(e){this.quaternion.setFromRotationMatrix(e)}setRotationFromQuaternion(e){this.quaternion.copy(e)}rotateOnAxis(e,t){return ha.setFromAxisAngle(e,t),this.quaternion.multiply(ha),this}rotateOnWorldAxis(e,t){return ha.setFromAxisAngle(e,t),this.quaternion.premultiply(ha),this}rotateX(e){return this.rotateOnAxis(_b,e)}rotateY(e){return this.rotateOnAxis(xb,e)}rotateZ(e){return this.rotateOnAxis(Sb,e)}translateOnAxis(e,t){return vb.copy(e).applyQuaternion(this.quaternion),this.position.add(vb.multiplyScalar(t)),this}translateX(e){return this.translateOnAxis(_b,e)}translateY(e){return this.translateOnAxis(xb,e)}translateZ(e){return this.translateOnAxis(Sb,e)}localToWorld(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(this.matrixWorld)}worldToLocal(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(wr.copy(this.matrixWorld).invert())}lookAt(e,t,i){e.isVector3?Cf.copy(e):Cf.set(e,t,i);let r=this.parent;this.updateWorldMatrix(!0,!1),il.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?wr.lookAt(il,Cf,this.up):wr.lookAt(Cf,il,this.up),this.quaternion.setFromRotationMatrix(wr),r&&(wr.extractRotation(r.matrixWorld),ha.setFromRotationMatrix(wr),this.quaternion.premultiply(ha.invert()))}add(e){if(arguments.length>1){for(let t=0;t<arguments.length;t++)this.add(arguments[t]);return this}return e===this?(He("Object3D.add: object can't be added as a child of itself.",e),this):(e&&e.isObject3D?(e.removeFromParent(),e.parent=this,this.children.push(e),e.dispatchEvent(Eb),pa.child=e,this.dispatchEvent(pa),pa.child=null):He("Object3D.add: object not an instance of THREE.Object3D.",e),this)}remove(e){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.remove(arguments[i]);return this}let t=this.children.indexOf(e);return t!==-1&&(e.parent=null,this.children.splice(t,1),e.dispatchEvent(sO),lv.child=e,this.dispatchEvent(lv),lv.child=null),this}removeFromParent(){let e=this.parent;return e!==null&&e.remove(this),this}clear(){return this.remove(...this.children)}attach(e){return this.updateWorldMatrix(!0,!1),wr.copy(this.matrixWorld).invert(),e.parent!==null&&(e.parent.updateWorldMatrix(!0,!1),wr.multiply(e.parent.matrixWorld)),e.applyMatrix4(wr),e.removeFromParent(),e.parent=this,this.children.push(e),e.updateWorldMatrix(!1,!0),e.dispatchEvent(Eb),pa.child=e,this.dispatchEvent(pa),pa.child=null,this}getObjectById(e){return this.getObjectByProperty("id",e)}getObjectByName(e){return this.getObjectByProperty("name",e)}getObjectByProperty(e,t){if(this[e]===t)return this;for(let i=0,r=this.children.length;i<r;i++){let s=this.children[i].getObjectByProperty(e,t);if(s!==void 0)return s}}getObjectsByProperty(e,t,i=[]){this[e]===t&&i.push(this);let r=this.children;for(let o=0,s=r.length;o<s;o++)r[o].getObjectsByProperty(e,t,i);return i}getWorldPosition(e){return this.updateWorldMatrix(!0,!1),e.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(il,e,rO),e}getWorldScale(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(il,oO,e),e}getWorldDirection(e){this.updateWorldMatrix(!0,!1);let t=this.matrixWorld.elements;return e.set(t[8],t[9],t[10]).normalize()}raycast(){}intersectsFrustum(){return!0}traverse(e){e(this);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].traverse(e)}traverseVisible(e){if(this.visible===!1)return;e(this);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].traverseVisible(e)}traverseAncestors(e){let t=this.parent;t!==null&&(e(t),t.traverseAncestors(e))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale);let e=this.pivot;if(e!==null){let t=e.x,i=e.y,r=e.z,o=this.matrix.elements;o[12]+=t-o[0]*t-o[4]*i-o[8]*r,o[13]+=i-o[1]*t-o[5]*i-o[9]*r,o[14]+=r-o[2]*t-o[6]*i-o[10]*r}this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(e){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||e)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,e=!0);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].updateMatrixWorld(e)}updateWorldMatrix(e,t,i=!1){let r=this.parent;if(e===!0&&r!==null&&r.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||i)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,i=!0),t===!0){let o=this.children;for(let s=0,a=o.length;s<a;s++)o[s].updateWorldMatrix(!1,!0,i)}}toJSON(e){let t=e===void 0||typeof e=="string",i={};t&&(e={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},i.metadata={version:4.7,type:"Object",generator:"Object3D.toJSON"});let r={};r.uuid=this.uuid,r.type=this.type,r.name=this.name,r.castShadow=this.castShadow,r.receiveShadow=this.receiveShadow,r.visible=this.visible,r.frustumCulled=this.frustumCulled,r.renderOrder=this.renderOrder,r.static=this.static,r.matrixAutoUpdate=this.matrixAutoUpdate,Object.keys(this.userData).length>0&&(r.userData=this.userData),r.layers=this.layers.mask,r.matrix=this.matrix.toArray(),r.up=this.up.toArray(),this.pivot!==null&&(r.pivot=this.pivot.toArray()),this.morphTargetDictionary!==void 0&&(r.morphTargetDictionary=Object.assign({},this.morphTargetDictionary)),this.morphTargetInfluences!==void 0&&(r.morphTargetInfluences=this.morphTargetInfluences.slice()),this.isInstancedMesh&&(r.type="InstancedMesh",r.count=this.count,r.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(r.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(r.type="BatchedMesh",r.perObjectFrustumCulled=this.perObjectFrustumCulled,r.sortObjects=this.sortObjects,r.drawRanges=this._drawRanges,r.reservedRanges=this._reservedRanges,r.geometryInfo=this._geometryInfo.map(a=>rt(he({},a),{boundingBox:a.boundingBox?a.boundingBox.toJSON():void 0,boundingSphere:a.boundingSphere?a.boundingSphere.toJSON():void 0})),r.instanceInfo=this._instanceInfo.map(a=>he({},a)),r.availableInstanceIds=this._availableInstanceIds.slice(),r.availableGeometryIds=this._availableGeometryIds.slice(),r.nextIndexStart=this._nextIndexStart,r.nextVertexStart=this._nextVertexStart,r.geometryCount=this._geometryCount,r.maxInstanceCount=this._maxInstanceCount,r.maxVertexCount=this._maxVertexCount,r.maxIndexCount=this._maxIndexCount,r.geometryInitialized=this._geometryInitialized,r.matricesTexture=this._matricesTexture.toJSON(e),r.indirectTexture=this._indirectTexture.toJSON(e),this._colorsTexture!==null&&(r.colorsTexture=this._colorsTexture.toJSON(e)),this.boundingSphere!==null&&(r.boundingSphere=this.boundingSphere.toJSON()),this.boundingBox!==null&&(r.boundingBox=this.boundingBox.toJSON()));function o(a,c){return a[c.uuid]===void 0&&(a[c.uuid]=c.toJSON(e)),c.uuid}if(this.isScene)this.background&&(this.background.isColor?r.background=this.background.toJSON():this.background.isTexture&&(r.background=this.background.toJSON(e).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(r.environment=this.environment.toJSON(e).uuid);else if(this.isMesh||this.isLine||this.isPoints){r.geometry=o(e.geometries,this.geometry);let a=this.geometry.parameters;if(a!==void 0&&a.shapes!==void 0){let c=a.shapes;if(Array.isArray(c))for(let l=0,u=c.length;l<u;l++){let d=c[l];o(e.shapes,d)}else o(e.shapes,c)}}if(this.isSkinnedMesh&&(r.bindMode=this.bindMode,r.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(o(e.skeletons,this.skeleton),r.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let a=[];for(let c=0,l=this.material.length;c<l;c++)a.push(o(e.materials,this.material[c]));r.material=a}else r.material=o(e.materials,this.material);if(this.children.length>0){r.children=[];for(let a=0;a<this.children.length;a++)r.children.push(this.children[a].toJSON(e).object)}if(this.animations.length>0){r.animations=[];for(let a=0;a<this.animations.length;a++){let c=this.animations[a];r.animations.push(o(e.animations,c))}}if(t){let a=s(e.geometries),c=s(e.materials),l=s(e.textures),u=s(e.images),d=s(e.shapes),f=s(e.skeletons),h=s(e.animations),g=s(e.nodes);a.length>0&&(i.geometries=a),c.length>0&&(i.materials=c),l.length>0&&(i.textures=l),u.length>0&&(i.images=u),d.length>0&&(i.shapes=d),f.length>0&&(i.skeletons=f),h.length>0&&(i.animations=h),g.length>0&&(i.nodes=g)}return i.object=r,i;function s(a){let c=[];for(let l in a){let u=a[l];delete u.metadata,c.push(u)}return c}}clone(e){return new this.constructor().copy(this,e)}copy(e,t=!0){if(this.name=e.name,this.up.copy(e.up),this.position.copy(e.position),this.rotation.order=e.rotation.order,this.quaternion.copy(e.quaternion),this.scale.copy(e.scale),this.pivot=e.pivot!==null?e.pivot.clone():null,this.matrix.copy(e.matrix),this.matrixWorld.copy(e.matrixWorld),this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrixWorldAutoUpdate=e.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=e.matrixWorldNeedsUpdate,this.layers.mask=e.layers.mask,this.visible=e.visible,this.castShadow=e.castShadow,this.receiveShadow=e.receiveShadow,this.frustumCulled=e.frustumCulled,this.renderOrder=e.renderOrder,this.static=e.static,this.animations=e.animations.slice(),this.userData=JSON.parse(JSON.stringify(e.userData)),t===!0)for(let i=0;i<e.children.length;i++){let r=e.children[i];this.add(r.clone())}return this}dispose(){this.dispatchEvent({type:"dispose"})}};zt.DEFAULT_UP=new F(0,1,0);zt.DEFAULT_MATRIX_AUTO_UPDATE=!0;zt.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0;var Pt=class extends zt{constructor(){super(),this.isGroup=!0,this.type="Group"}},aO={type:"move"},Oa=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new Pt,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new Pt,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new F,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new F),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new Pt,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new F,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new F,this._grip.eventsEnabled=!1),this._grip}dispatchEvent(e){return this._targetRay!==null&&this._targetRay.dispatchEvent(e),this._grip!==null&&this._grip.dispatchEvent(e),this._hand!==null&&this._hand.dispatchEvent(e),this}connect(e){if(e&&e.hand){let t=this._hand;if(t)for(let i of e.hand.values())this._getHandJoint(t,i)}return this.dispatchEvent({type:"connected",data:e}),this}disconnect(e){return this.dispatchEvent({type:"disconnected",data:e}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(e,t,i){let r=null,o=null,s=null,a=this._targetRay,c=this._grip,l=this._hand;if(e&&t.session.visibilityState!=="visible-blurred"){if(l&&e.hand){s=!0;for(let _ of e.hand.values()){let p=t.getJointPose(_,i),m=this._getHandJoint(l,_);p!==null&&(m.matrix.fromArray(p.transform.matrix),m.matrix.decompose(m.position,m.quaternion,m.scale),m.matrixWorldNeedsUpdate=!0,m.jointRadius=p.radius),m.visible=p!==null}let u=l.joints["index-finger-tip"],d=l.joints["thumb-tip"],f=u.position.distanceTo(d.position),h=.02,g=.005;l.inputState.pinching&&f>h+g?(l.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:e.handedness,target:this})):!l.inputState.pinching&&f<=h-g&&(l.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:e.handedness,target:this}))}else c!==null&&e.gripSpace&&(o=t.getPose(e.gripSpace,i),o!==null&&(c.matrix.fromArray(o.transform.matrix),c.matrix.decompose(c.position,c.quaternion,c.scale),c.matrixWorldNeedsUpdate=!0,o.linearVelocity?(c.hasLinearVelocity=!0,c.linearVelocity.copy(o.linearVelocity)):c.hasLinearVelocity=!1,o.angularVelocity?(c.hasAngularVelocity=!0,c.angularVelocity.copy(o.angularVelocity)):c.hasAngularVelocity=!1,c.eventsEnabled&&c.dispatchEvent({type:"gripUpdated",data:e,target:this})));a!==null&&(r=t.getPose(e.targetRaySpace,i),r===null&&o!==null&&(r=o),r!==null&&(a.matrix.fromArray(r.transform.matrix),a.matrix.decompose(a.position,a.quaternion,a.scale),a.matrixWorldNeedsUpdate=!0,r.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(r.linearVelocity)):a.hasLinearVelocity=!1,r.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(r.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(aO)))}return a!==null&&(a.visible=r!==null),c!==null&&(c.visible=o!==null),l!==null&&(l.visible=s!==null),this}_getHandJoint(e,t){if(e.joints[t.jointName]===void 0){let i=new Pt;i.matrixAutoUpdate=!1,i.visible=!1,e.joints[t.jointName]=i,e.add(i)}return e.joints[t.jointName]}},ww={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},io={h:0,s:0,l:0},If={h:0,s:0,l:0};function uv(n,e,t){return t<0&&(t+=1),t>1&&(t-=1),t<1/6?n+(e-n)*6*t:t<1/2?e:t<2/3?n+(e-n)*6*(2/3-t):n}var Ye=class{constructor(e,t,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(e,t,i)}set(e,t,i){if(t===void 0&&i===void 0){let r=e;r&&r.isColor?this.copy(r):typeof r=="number"?this.setHex(r):typeof r=="string"&&this.setStyle(r)}else this.setRGB(e,t,i);return this}setScalar(e){return this.r=e,this.g=e,this.b=e,this}setHex(e,t=an){return e=Math.floor(e),this.r=(e>>16&255)/255,this.g=(e>>8&255)/255,this.b=(e&255)/255,st.colorSpaceToWorking(this,t),this}setRGB(e,t,i,r=st.workingColorSpace){return this.r=e,this.g=t,this.b=i,st.colorSpaceToWorking(this,r),this}setHSL(e,t,i,r=st.workingColorSpace){if(e=r0(e,1),t=at(t,0,1),i=at(i,0,1),t===0)this.r=this.g=this.b=i;else{let o=i<=.5?i*(1+t):i+t-i*t,s=2*i-o;this.r=uv(s,o,e+1/3),this.g=uv(s,o,e),this.b=uv(s,o,e-1/3)}return st.colorSpaceToWorking(this,r),this}setStyle(e,t=an){function i(o){o!==void 0&&parseFloat(o)<1&&ke("Color: Alpha component of "+e+" will be ignored.")}let r;if(r=/^(\w+)\(([^\)]*)\)/.exec(e)){let o,s=r[1],a=r[2];switch(s){case"rgb":case"rgba":if(o=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(o[4]),this.setRGB(Math.min(255,parseInt(o[1],10))/255,Math.min(255,parseInt(o[2],10))/255,Math.min(255,parseInt(o[3],10))/255,t);if(o=/^\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(o[4]),this.setRGB(Math.min(100,parseFloat(o[1]))/100,Math.min(100,parseFloat(o[2]))/100,Math.min(100,parseFloat(o[3]))/100,t);break;case"hsl":case"hsla":if(o=/^\s*([+-]?(?:\d+(?:\.\d+)?|\.\d+))\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(o[4]),this.setHSL(parseFloat(o[1])/360,parseFloat(o[2])/100,parseFloat(o[3])/100,t);break;default:ke("Color: Unknown color model "+e)}}else if(r=/^\#([A-Fa-f\d]+)$/.exec(e)){let o=r[1],s=o.length;if(s===3)return this.setRGB(parseInt(o.charAt(0),16)/15,parseInt(o.charAt(1),16)/15,parseInt(o.charAt(2),16)/15,t);if(s===6)return this.setHex(parseInt(o,16),t);ke("Color: Invalid hex color "+e)}else if(e&&e.length>0)return this.setColorName(e,t);return this}setColorName(e,t=an){let i=ww[e.toLowerCase()];return i!==void 0?this.setHex(i,t):ke("Color: Unknown color "+e),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(e){return this.r=e.r,this.g=e.g,this.b=e.b,this}copySRGBToLinear(e){return this.r=Rr(e.r),this.g=Rr(e.g),this.b=Rr(e.b),this}copyLinearToSRGB(e){return this.r=Ta(e.r),this.g=Ta(e.g),this.b=Ta(e.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(e=an){return st.workingToColorSpace(Cn.copy(this),e),Math.round(at(Cn.r*255,0,255))*65536+Math.round(at(Cn.g*255,0,255))*256+Math.round(at(Cn.b*255,0,255))}getHexString(e=an){return("000000"+this.getHex(e).toString(16)).slice(-6)}getHSL(e,t=st.workingColorSpace){st.workingToColorSpace(Cn.copy(this),t);let i=Cn.r,r=Cn.g,o=Cn.b,s=Math.max(i,r,o),a=Math.min(i,r,o),c,l,u=(a+s)/2;if(a===s)c=0,l=0;else{let d=s-a;switch(l=u<=.5?d/(s+a):d/(2-s-a),s){case i:c=(r-o)/d+(r<o?6:0);break;case r:c=(o-i)/d+2;break;case o:c=(i-r)/d+4;break}c/=6}return e.h=c,e.s=l,e.l=u,e}getRGB(e,t=st.workingColorSpace){return st.workingToColorSpace(Cn.copy(this),t),e.r=Cn.r,e.g=Cn.g,e.b=Cn.b,e}getStyle(e=an){st.workingToColorSpace(Cn.copy(this),e);let t=Cn.r,i=Cn.g,r=Cn.b;return e!==an?`color(${e} ${t.toFixed(3)} ${i.toFixed(3)} ${r.toFixed(3)})`:`rgb(${Math.round(t*255)},${Math.round(i*255)},${Math.round(r*255)})`}offsetHSL(e,t,i){return this.getHSL(io),this.setHSL(io.h+e,io.s+t,io.l+i)}add(e){return this.r+=e.r,this.g+=e.g,this.b+=e.b,this}addColors(e,t){return this.r=e.r+t.r,this.g=e.g+t.g,this.b=e.b+t.b,this}addScalar(e){return this.r+=e,this.g+=e,this.b+=e,this}sub(e){return this.r=Math.max(0,this.r-e.r),this.g=Math.max(0,this.g-e.g),this.b=Math.max(0,this.b-e.b),this}multiply(e){return this.r*=e.r,this.g*=e.g,this.b*=e.b,this}multiplyScalar(e){return this.r*=e,this.g*=e,this.b*=e,this}lerp(e,t){return this.r+=(e.r-this.r)*t,this.g+=(e.g-this.g)*t,this.b+=(e.b-this.b)*t,this}lerpColors(e,t,i){return this.r=e.r+(t.r-e.r)*i,this.g=e.g+(t.g-e.g)*i,this.b=e.b+(t.b-e.b)*i,this}lerpHSL(e,t){this.getHSL(io),e.getHSL(If);let i=dl(io.h,If.h,t),r=dl(io.s,If.s,t),o=dl(io.l,If.l,t);return this.setHSL(i,r,o),this}setFromVector3(e){return this.r=e.x,this.g=e.y,this.b=e.z,this}applyMatrix3(e){let t=this.r,i=this.g,r=this.b,o=e.elements;return this.r=o[0]*t+o[3]*i+o[6]*r,this.g=o[1]*t+o[4]*i+o[7]*r,this.b=o[2]*t+o[5]*i+o[8]*r,this}equals(e){return e.r===this.r&&e.g===this.g&&e.b===this.b}fromArray(e,t=0){return this.r=e[t],this.g=e[t+1],this.b=e[t+2],this}toArray(e=[],t=0){return e[t]=this.r,e[t+1]=this.g,e[t+2]=this.b,e}fromBufferAttribute(e,t){return this.r=e.getX(t),this.g=e.getY(t),this.b=e.getZ(t),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},Cn=new Ye;Ye.NAMES=ww;var yl=class n{constructor(e,t=25e-5){this.isFogExp2=!0,this.name="",this.color=new Ye(e),this.density=t}clone(){return new n(this.color,this.density)}toJSON(){return{type:"FogExp2",name:this.name,color:this.color.getHex(),density:this.density}}};var as=class extends zt{constructor(){super(),this.isScene=!0,this.type="Scene",this.background=null,this.environment=null,this.fog=null,this.backgroundBlurriness=0,this.backgroundIntensity=1,this.backgroundRotation=new vi,this.environmentIntensity=1,this.environmentRotation=new vi,this.overrideMaterial=null,typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}copy(e,t){return super.copy(e,t),this.background=e.background!==null?e.background.clone():null,this.environment=e.environment!==null?e.environment.clone():null,this.fog=e.fog!==null?e.fog.clone():null,this.backgroundBlurriness=e.backgroundBlurriness,this.backgroundIntensity=e.backgroundIntensity,this.backgroundRotation.copy(e.backgroundRotation),this.environmentIntensity=e.environmentIntensity,this.environmentRotation.copy(e.environmentRotation),this.overrideMaterial=e.overrideMaterial!==null?e.overrideMaterial.clone():null,this.matrixAutoUpdate=e.matrixAutoUpdate,this}toJSON(e){let t=super.toJSON(e);return this.fog!==null&&(t.object.fog=this.fog.toJSON()),t.object.backgroundBlurriness=this.backgroundBlurriness,t.object.backgroundIntensity=this.backgroundIntensity,t.object.backgroundRotation=this.backgroundRotation.toArray(),t.object.environmentIntensity=this.environmentIntensity,t.object.environmentRotation=this.environmentRotation.toArray(),t}},Fi=new F,Tr=new F,dv=new F,Cr=new F,ma=new F,ga=new F,Mb=new F,fv=new F,hv=new F,pv=new F,mv=new Lt,gv=new Lt,yv=new Lt,ao=class n{constructor(e=new F,t=new F,i=new F){this.a=e,this.b=t,this.c=i}static getNormal(e,t,i,r){r.subVectors(i,t),Fi.subVectors(e,t),r.cross(Fi);let o=r.lengthSq();return o>0?r.multiplyScalar(1/Math.sqrt(o)):r.set(0,0,0)}static getBarycoord(e,t,i,r,o){Fi.subVectors(r,t),Tr.subVectors(i,t),dv.subVectors(e,t);let s=Fi.dot(Fi),a=Fi.dot(Tr),c=Fi.dot(dv),l=Tr.dot(Tr),u=Tr.dot(dv),d=s*l-a*a;if(d===0)return o.set(0,0,0),null;let f=1/d,h=(l*c-a*u)*f,g=(s*u-a*c)*f;return o.set(1-h-g,g,h)}static containsPoint(e,t,i,r){return this.getBarycoord(e,t,i,r,Cr)===null?!1:Cr.x>=0&&Cr.y>=0&&Cr.x+Cr.y<=1}static getInterpolation(e,t,i,r,o,s,a,c){return this.getBarycoord(e,t,i,r,Cr)===null?(c.x=0,c.y=0,"z"in c&&(c.z=0),"w"in c&&(c.w=0),null):(c.setScalar(0),c.addScaledVector(o,Cr.x),c.addScaledVector(s,Cr.y),c.addScaledVector(a,Cr.z),c)}static getInterpolatedAttribute(e,t,i,r,o,s){return mv.setScalar(0),gv.setScalar(0),yv.setScalar(0),mv.fromBufferAttribute(e,t),gv.fromBufferAttribute(e,i),yv.fromBufferAttribute(e,r),s.setScalar(0),s.addScaledVector(mv,o.x),s.addScaledVector(gv,o.y),s.addScaledVector(yv,o.z),s}static isFrontFacing(e,t,i,r){return Fi.subVectors(i,t),Tr.subVectors(e,t),Fi.cross(Tr).dot(r)<0}set(e,t,i){return this.a.copy(e),this.b.copy(t),this.c.copy(i),this}setFromPointsAndIndices(e,t,i,r){return this.a.copy(e[t]),this.b.copy(e[i]),this.c.copy(e[r]),this}setFromAttributeAndIndices(e,t,i,r){return this.a.fromBufferAttribute(e,t),this.b.fromBufferAttribute(e,i),this.c.fromBufferAttribute(e,r),this}clone(){return new this.constructor().copy(this)}copy(e){return this.a.copy(e.a),this.b.copy(e.b),this.c.copy(e.c),this}getArea(){return Fi.subVectors(this.c,this.b),Tr.subVectors(this.a,this.b),Fi.cross(Tr).length()*.5}getMidpoint(e){return e.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(e){return n.getNormal(this.a,this.b,this.c,e)}getPlane(e){return e.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(e,t){return n.getBarycoord(e,this.a,this.b,this.c,t)}getInterpolation(e,t,i,r,o){return n.getInterpolation(e,this.a,this.b,this.c,t,i,r,o)}containsPoint(e){return n.containsPoint(e,this.a,this.b,this.c)}isFrontFacing(e){return n.isFrontFacing(this.a,this.b,this.c,e)}intersectsBox(e){return e.intersectsTriangle(this)}closestPointToPoint(e,t){let i=this.a,r=this.b,o=this.c,s,a;ma.subVectors(r,i),ga.subVectors(o,i),fv.subVectors(e,i);let c=ma.dot(fv),l=ga.dot(fv);if(c<=0&&l<=0)return t.copy(i);hv.subVectors(e,r);let u=ma.dot(hv),d=ga.dot(hv);if(u>=0&&d<=u)return t.copy(r);let f=c*d-u*l;if(f<=0&&c>=0&&u<=0&&c-u>0)return s=c/(c-u),t.copy(i).addScaledVector(ma,s);pv.subVectors(e,o);let h=ma.dot(pv),g=ga.dot(pv);if(g>=0&&h<=g)return t.copy(o);let _=h*l-c*g;if(_<=0&&l>=0&&g<=0)return a=l/(l-g),t.copy(i).addScaledVector(ga,a);let p=u*g-h*d;if(p<=0&&d-u>=0&&h-g>=0)return Mb.subVectors(o,r),a=(d-u)/(d-u+(h-g)),t.copy(r).addScaledVector(Mb,a);let m=1/(p+_+f);return s=_*m,a=f*m,t.copy(i).addScaledVector(ma,s).addScaledVector(ga,a)}equals(e){return e.a.equals(this.a)&&e.b.equals(this.b)&&e.c.equals(this.c)}},Bi=class{constructor(e=new F(1/0,1/0,1/0),t=new F(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=e,this.max=t}set(e,t){return this.min.copy(e),this.max.copy(t),this}setFromArray(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t+=3)this.expandByPoint(ki.fromArray(e,t));return this}setFromBufferAttribute(e){this.makeEmpty();for(let t=0,i=e.count;t<i;t++)this.expandByPoint(ki.fromBufferAttribute(e,t));return this}setFromPoints(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t++)this.expandByPoint(e[t]);return this}setFromCenterAndSize(e,t){let i=ki.copy(t).multiplyScalar(.5);return this.min.copy(e).sub(i),this.max.copy(e).add(i),this}setFromObject(e,t=!1){return this.makeEmpty(),this.expandByObject(e,t)}clone(){return new this.constructor().copy(this)}copy(e){return this.min.copy(e.min),this.max.copy(e.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(e){return this.isEmpty()?e.set(0,0,0):e.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(e){return this.isEmpty()?e.set(0,0,0):e.subVectors(this.max,this.min)}expandByPoint(e){return this.min.min(e),this.max.max(e),this}expandByVector(e){return this.min.sub(e),this.max.add(e),this}expandByScalar(e){return this.min.addScalar(-e),this.max.addScalar(e),this}expandByObject(e,t=!1){e.updateWorldMatrix(!1,!1);let i=e.geometry;if(i!==void 0){let o=i.getAttribute("position");if(t===!0&&o!==void 0&&e.isInstancedMesh!==!0&&e.isBatchedMesh!==!0)for(let s=0,a=o.count;s<a;s++)e.isMesh===!0?e.getVertexPosition(s,ki):ki.fromBufferAttribute(o,s),ki.applyMatrix4(e.matrixWorld),this.expandByPoint(ki);else e.boundingBox!==void 0?(e.boundingBox===null&&e.computeBoundingBox(),Af.copy(e.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),Af.copy(i.boundingBox)),Af.applyMatrix4(e.matrixWorld),this.union(Af)}let r=e.children;for(let o=0,s=r.length;o<s;o++)this.expandByObject(r[o],t);return this}containsPoint(e){return e.x>=this.min.x&&e.x<=this.max.x&&e.y>=this.min.y&&e.y<=this.max.y&&e.z>=this.min.z&&e.z<=this.max.z}containsBox(e){return this.min.x<=e.min.x&&e.max.x<=this.max.x&&this.min.y<=e.min.y&&e.max.y<=this.max.y&&this.min.z<=e.min.z&&e.max.z<=this.max.z}getParameter(e,t){return t.set((e.x-this.min.x)/(this.max.x-this.min.x),(e.y-this.min.y)/(this.max.y-this.min.y),(e.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(e){return e.max.x>=this.min.x&&e.min.x<=this.max.x&&e.max.y>=this.min.y&&e.min.y<=this.max.y&&e.max.z>=this.min.z&&e.min.z<=this.max.z}intersectsSphere(e){return this.clampPoint(e.center,ki),ki.distanceToSquared(e.center)<=e.radius*e.radius}intersectsPlane(e){let t,i;return e.normal.x>0?(t=e.normal.x*this.min.x,i=e.normal.x*this.max.x):(t=e.normal.x*this.max.x,i=e.normal.x*this.min.x),e.normal.y>0?(t+=e.normal.y*this.min.y,i+=e.normal.y*this.max.y):(t+=e.normal.y*this.max.y,i+=e.normal.y*this.min.y),e.normal.z>0?(t+=e.normal.z*this.min.z,i+=e.normal.z*this.max.z):(t+=e.normal.z*this.max.z,i+=e.normal.z*this.min.z),t<=-e.constant&&i>=-e.constant}intersectsTriangle(e){if(this.isEmpty())return!1;this.getCenter(rl),Rf.subVectors(this.max,rl),ya.subVectors(e.a,rl),va.subVectors(e.b,rl),_a.subVectors(e.c,rl),ro.subVectors(va,ya),oo.subVectors(_a,va),is.subVectors(ya,_a);let t=[0,-ro.z,ro.y,0,-oo.z,oo.y,0,-is.z,is.y,ro.z,0,-ro.x,oo.z,0,-oo.x,is.z,0,-is.x,-ro.y,ro.x,0,-oo.y,oo.x,0,-is.y,is.x,0];return!vv(t,ya,va,_a,Rf)||(t=[1,0,0,0,1,0,0,0,1],!vv(t,ya,va,_a,Rf))?!1:(Df.crossVectors(ro,oo),t=[Df.x,Df.y,Df.z],vv(t,ya,va,_a,Rf))}clampPoint(e,t){return t.copy(e).clamp(this.min,this.max)}distanceToPoint(e){return this.clampPoint(e,ki).distanceTo(e)}getBoundingSphere(e){return this.isEmpty()?e.makeEmpty():(this.getCenter(e.center),e.radius=this.getSize(ki).length()*.5),e}intersect(e){return this.min.max(e.min),this.max.min(e.max),this.isEmpty()&&this.makeEmpty(),this}union(e){return this.min.min(e.min),this.max.max(e.max),this}applyMatrix4(e){return this.isEmpty()?this:(Ir[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(e),Ir[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(e),Ir[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(e),Ir[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(e),Ir[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(e),Ir[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(e),Ir[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(e),Ir[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(e),this.setFromPoints(Ir),this)}translate(e){return this.min.add(e),this.max.add(e),this}equals(e){return e.min.equals(this.min)&&e.max.equals(this.max)}toJSON(){return{min:this.min.toArray(),max:this.max.toArray()}}fromJSON(e){return this.min.fromArray(e.min),this.max.fromArray(e.max),this}},Ir=[new F,new F,new F,new F,new F,new F,new F,new F],ki=new F,Af=new Bi,ya=new F,va=new F,_a=new F,ro=new F,oo=new F,is=new F,rl=new F,Rf=new F,Df=new F,rs=new F;function vv(n,e,t,i,r){for(let o=0,s=n.length-3;o<=s;o+=3){rs.fromArray(n,o);let a=r.x*Math.abs(rs.x)+r.y*Math.abs(rs.y)+r.z*Math.abs(rs.z),c=e.dot(rs),l=t.dot(rs),u=i.dot(rs);if(Math.max(-Math.max(c,l,u),Math.min(c,l,u))>a)return!1}return!0}var Xt=new F,Nf=new et,cO=0,ti=class extends ir{constructor(e,t,i=!1){if(super(),Array.isArray(e))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,Object.defineProperty(this,"id",{value:cO++}),this.name="",this.array=e,this.itemSize=t,this.count=e!==void 0?e.length/t:0,this.normalized=i,this.usage=vw,this.updateRanges=[],this.gpuType=xi,this.version=0,this._normalizationScale=e!==void 0?s0(e):void 0}onUploadCallback(){}set needsUpdate(e){e===!0&&this.version++}setUsage(e){return this.usage=e,this}addUpdateRange(e,t){this.updateRanges.push({start:e,count:t})}clearUpdateRanges(){this.updateRanges.length=0}copy(e){return this.name=e.name,this.array=new e.array.constructor(e.array),this.itemSize=e.itemSize,this.count=e.count,this.normalized=e.normalized,this.usage=e.usage,this.gpuType=e.gpuType,this._normalizationScale=e._normalizationScale,this}copyAt(e,t,i){e*=this.itemSize,i*=t.itemSize;for(let r=0,o=this.itemSize;r<o;r++)this.array[e+r]=t.array[i+r];return this}copyArray(e){return this.array.set(e),this}applyMatrix3(e){if(this.itemSize===2)for(let t=0,i=this.count;t<i;t++)Nf.fromBufferAttribute(this,t),Nf.applyMatrix3(e),this.setXY(t,Nf.x,Nf.y);else if(this.itemSize===3)for(let t=0,i=this.count;t<i;t++)Xt.fromBufferAttribute(this,t),Xt.applyMatrix3(e),this.setXYZ(t,Xt.x,Xt.y,Xt.z);return this}applyMatrix4(e){for(let t=0,i=this.count;t<i;t++)Xt.fromBufferAttribute(this,t),Xt.applyMatrix4(e),this.setXYZ(t,Xt.x,Xt.y,Xt.z);return this}applyNormalMatrix(e){for(let t=0,i=this.count;t<i;t++)Xt.fromBufferAttribute(this,t),Xt.applyNormalMatrix(e),this.setXYZ(t,Xt.x,Xt.y,Xt.z);return this}transformDirection(e){for(let t=0,i=this.count;t<i;t++)Xt.fromBufferAttribute(this,t),Xt.transformDirection(e),this.setXYZ(t,Xt.x,Xt.y,Xt.z);return this}set(e,t=0){return this.array.set(e,t),this}getComponent(e,t){let i=this.array[e*this.itemSize+t];return this.normalized&&(i=this._denormalize(i)),i}setComponent(e,t,i){return this.normalized&&(i=this._normalize(i)),this.array[e*this.itemSize+t]=i,this}getX(e){let t=this.array[e*this.itemSize];return this.normalized&&(t=this._denormalize(t)),t}setX(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize]=t,this}getY(e){let t=this.array[e*this.itemSize+1];return this.normalized&&(t=this._denormalize(t)),t}setY(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize+1]=t,this}getZ(e){let t=this.array[e*this.itemSize+2];return this.normalized&&(t=this._denormalize(t)),t}setZ(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize+2]=t,this}getW(e){let t=this.array[e*this.itemSize+3];return this.normalized&&(t=this._denormalize(t)),t}setW(e,t){return this.normalized&&(t=this._normalize(t)),this.array[e*this.itemSize+3]=t,this}setXY(e,t,i){return e*=this.itemSize,this.normalized&&(t=this._normalize(t),i=this._normalize(i)),this.array[e+0]=t,this.array[e+1]=i,this}setXYZ(e,t,i,r){return e*=this.itemSize,this.normalized&&(t=this._normalize(t),i=this._normalize(i),r=this._normalize(r)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this}setXYZW(e,t,i,r,o){return e*=this.itemSize,this.normalized&&(t=this._normalize(t),i=this._normalize(i),r=this._normalize(r),o=this._normalize(o)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this.array[e+3]=o,this}onUpload(e){return this.onUploadCallback=e,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let e={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return e.name=this.name,e.usage=this.usage,e.gpuType=this.gpuType,e}dispose(){this.dispatchEvent({type:"dispose"})}_denormalize(e){let t=this._normalizationScale;return t!==void 0?Math.max(e/t,-1):Mw(e,this.array)}_normalize(e){let t=this._normalizationScale;return t!==void 0?Math.round(e*t):bw(e,this.array)}};var vl=class extends ti{constructor(e,t,i){super(new Uint16Array(e),t,i)}};var _l=class extends ti{constructor(e,t,i){super(new Uint32Array(e),t,i)}};var Ot=class extends ti{constructor(e,t,i){super(new Float32Array(e),t,i)}},lO=new Bi,ol=new F,_v=new F,Nr=class{constructor(e=new F,t=-1){this.isSphere=!0,this.center=e,this.radius=t}set(e,t){return this.center.copy(e),this.radius=t,this}setFromPoints(e,t){let i=this.center;t!==void 0?i.copy(t):lO.setFromPoints(e).getCenter(i);let r=0;for(let o=0,s=e.length;o<s;o++)r=Math.max(r,i.distanceToSquared(e[o]));return this.radius=Math.sqrt(r),this}copy(e){return this.center.copy(e.center),this.radius=e.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(e){return e.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(e){return e.distanceTo(this.center)-this.radius}intersectsSphere(e){let t=this.radius+e.radius;return e.center.distanceToSquared(this.center)<=t*t}intersectsBox(e){return e.intersectsSphere(this)}intersectsPlane(e){return Math.abs(e.distanceToPoint(this.center))<=this.radius}clampPoint(e,t){let i=this.center.distanceToSquared(e);return t.copy(e),i>this.radius*this.radius&&(t.sub(this.center).normalize(),t.multiplyScalar(this.radius).add(this.center)),t}getBoundingBox(e){return this.isEmpty()?(e.makeEmpty(),e):(e.set(this.center,this.center),e.expandByScalar(this.radius),e)}applyMatrix4(e){return this.center.applyMatrix4(e),this.radius=this.radius*e.getMaxScaleOnAxis(),this}translate(e){return this.center.add(e),this}expandByPoint(e){if(this.isEmpty())return this.center.copy(e),this.radius=0,this;ol.subVectors(e,this.center);let t=ol.lengthSq();if(t>this.radius*this.radius){let i=Math.sqrt(t),r=(i-this.radius)*.5;this.center.addScaledVector(ol,r/i),this.radius+=r}return this}union(e){return e.isEmpty()?this:this.isEmpty()?(this.copy(e),this):(this.center.equals(e.center)===!0?this.radius=Math.max(this.radius,e.radius):(_v.subVectors(e.center,this.center).setLength(e.radius),this.expandByPoint(ol.copy(e.center).add(_v)),this.expandByPoint(ol.copy(e.center).sub(_v))),this)}equals(e){return e.center.equals(this.center)&&e.radius===this.radius}clone(){return new this.constructor().copy(this)}toJSON(){return{radius:this.radius,center:this.center.toArray()}}fromJSON(e){return this.radius=e.radius,this.center.fromArray(e.center),this}},uO=0,gi=new wt,xv=new zt,xa=new F,ei=new Bi,sl=new Bi,sn=new F,kn=class n extends ir{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:uO++}),this.uuid=Wa(),this.name="",this.type="BufferGeometry",this.index=null,this.indirect=null,this.indirectOffset=0,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={},this._transformed=!1}getIndex(){return this.index}setIndex(e){return Array.isArray(e)?this.index=new(LP(e)?_l:vl)(e,1):this.index=e,this}setIndirect(e,t=0){return this.indirect=e,this.indirectOffset=t,this}getIndirect(){return this.indirect}getAttribute(e){return this.attributes[e]}setAttribute(e,t){return this.attributes[e]=t,this}deleteAttribute(e){return delete this.attributes[e],this}hasAttribute(e){return this.attributes[e]!==void 0}addGroup(e,t,i=0){this.groups.push({start:e,count:t,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(e,t){this.drawRange.start=e,this.drawRange.count=t}applyMatrix4(e){let t=this.attributes.position;t!==void 0&&(t.applyMatrix4(e),t.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let o=new Ve().getNormalMatrix(e);i.applyNormalMatrix(o),i.needsUpdate=!0}let r=this.attributes.tangent;return r!==void 0&&(r.transformDirection(e),r.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this._transformed=!0,this}applyQuaternion(e){return gi.makeRotationFromQuaternion(e),this.applyMatrix4(gi),this}rotateX(e){return gi.makeRotationX(e),this.applyMatrix4(gi),this}rotateY(e){return gi.makeRotationY(e),this.applyMatrix4(gi),this}rotateZ(e){return gi.makeRotationZ(e),this.applyMatrix4(gi),this}translate(e,t,i){return gi.makeTranslation(e,t,i),this.applyMatrix4(gi),this}scale(e,t,i){return gi.makeScale(e,t,i),this.applyMatrix4(gi),this}lookAt(e){return xv.lookAt(e),xv.updateMatrix(),this.applyMatrix4(xv.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(xa).negate(),this.translate(xa.x,xa.y,xa.z),this}setFromPoints(e){let t=this.getAttribute("position");if(t===void 0){let i=[];for(let r=0,o=e.length;r<o;r++){let s=e[r];i.push(s.x,s.y,s.z||0)}this.setAttribute("position",new Ot(i,3))}else{let i=Math.min(e.length,t.count);for(let r=0;r<i;r++){let o=e[r];t.setXYZ(r,o.x,o.y,o.z||0)}e.length>t.count&&ke("BufferGeometry: Buffer size too small for points data. Use .dispose() and create a new geometry."),t.needsUpdate=!0}return this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new Bi);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){He("BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box.",this),this.boundingBox.set(new F(-1/0,-1/0,-1/0),new F(1/0,1/0,1/0));return}if(e!==void 0){if(this.boundingBox.setFromBufferAttribute(e),t)for(let i=0,r=t.length;i<r;i++){let o=t[i];ei.setFromBufferAttribute(o),this.morphTargetsRelative?(sn.addVectors(this.boundingBox.min,ei.min),this.boundingBox.expandByPoint(sn),sn.addVectors(this.boundingBox.max,ei.max),this.boundingBox.expandByPoint(sn)):(this.boundingBox.expandByPoint(ei.min),this.boundingBox.expandByPoint(ei.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&He('BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new Nr);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){He("BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere.",this),this.boundingSphere.set(new F,1/0);return}if(e){let i=this.boundingSphere.center;if(ei.setFromBufferAttribute(e),t)for(let o=0,s=t.length;o<s;o++){let a=t[o];sl.setFromBufferAttribute(a),this.morphTargetsRelative?(sn.addVectors(ei.min,sl.min),ei.expandByPoint(sn),sn.addVectors(ei.max,sl.max),ei.expandByPoint(sn)):(ei.expandByPoint(sl.min),ei.expandByPoint(sl.max))}ei.getCenter(i);let r=0;for(let o=0,s=e.count;o<s;o++)sn.fromBufferAttribute(e,o),r=Math.max(r,i.distanceToSquared(sn));if(t)for(let o=0,s=t.length;o<s;o++){let a=t[o],c=this.morphTargetsRelative;for(let l=0,u=a.count;l<u;l++)sn.fromBufferAttribute(a,l),c&&(xa.fromBufferAttribute(e,l),sn.add(xa)),r=Math.max(r,i.distanceToSquared(sn))}this.boundingSphere.radius=Math.sqrt(r),isNaN(this.boundingSphere.radius)&&He('BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let e=this.index,t=this.attributes;if(e===null||t.position===void 0||t.normal===void 0||t.uv===void 0){He("BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=t.position,r=t.normal,o=t.uv,s=this.getAttribute("tangent");(s===void 0||s.count!==i.count)&&(s=new ti(new Float32Array(4*i.count),4),this.setAttribute("tangent",s));let a=[],c=[],l=new Uint8Array(i.count);for(let k=0;k<i.count;k++)a[k]=new F,c[k]=new F;let u=new F,d=new F,f=new F,h=new et,g=new et,_=new et,p=new F,m=new F;function S(k,P,L){l[k]=l[P]=l[L]=1,u.fromBufferAttribute(i,k),d.fromBufferAttribute(i,P),f.fromBufferAttribute(i,L),h.fromBufferAttribute(o,k),g.fromBufferAttribute(o,P),_.fromBufferAttribute(o,L),d.sub(u),f.sub(u),g.sub(h),_.sub(h);let U=1/(g.x*_.y-_.x*g.y);isFinite(U)&&(p.copy(d).multiplyScalar(_.y).addScaledVector(f,-g.y).multiplyScalar(U),m.copy(f).multiplyScalar(g.x).addScaledVector(d,-_.x).multiplyScalar(U),a[k].add(p),a[P].add(p),a[L].add(p),c[k].add(m),c[P].add(m),c[L].add(m))}let I=this.groups;I.length===0&&(I=[{start:0,count:e.count}]);for(let k=0,P=I.length;k<P;++k){let L=I[k],U=L.start,$=L.count;for(let N=U,j=U+$;N<j;N+=3)S(e.getX(N+0),e.getX(N+1),e.getX(N+2))}let w=new F,A=new F,C=new F,y=new F;function E(k){C.fromBufferAttribute(r,k),y.copy(C);let P=a[k];w.copy(P),w.sub(C.multiplyScalar(C.dot(P))).normalize(),A.crossVectors(y,P);let U=A.dot(c[k])<0?-1:1;s.setXYZW(k,w.x,w.y,w.z,U)}for(let k=0,P=i.count;k<P;++k)l[k]&&E(k);this._transformed=!0}computeVertexNormals(){let e=this.index,t=this.getAttribute("position");if(t!==void 0){let i=this.getAttribute("normal");if(i===void 0||i.count!==t.count)i=new ti(new Float32Array(t.count*3),3),this.setAttribute("normal",i);else for(let f=0,h=i.count;f<h;f++)i.setXYZ(f,0,0,0);let r=new F,o=new F,s=new F,a=new F,c=new F,l=new F,u=new F,d=new F;if(e)for(let f=0,h=e.count;f<h;f+=3){let g=e.getX(f+0),_=e.getX(f+1),p=e.getX(f+2);r.fromBufferAttribute(t,g),o.fromBufferAttribute(t,_),s.fromBufferAttribute(t,p),u.subVectors(s,o),d.subVectors(r,o),u.cross(d),a.fromBufferAttribute(i,g),c.fromBufferAttribute(i,_),l.fromBufferAttribute(i,p),a.add(u),c.add(u),l.add(u),i.setXYZ(g,a.x,a.y,a.z),i.setXYZ(_,c.x,c.y,c.z),i.setXYZ(p,l.x,l.y,l.z)}else for(let f=0,h=t.count;f<h;f+=3)r.fromBufferAttribute(t,f+0),o.fromBufferAttribute(t,f+1),s.fromBufferAttribute(t,f+2),u.subVectors(s,o),d.subVectors(r,o),u.cross(d),i.setXYZ(f+0,u.x,u.y,u.z),i.setXYZ(f+1,u.x,u.y,u.z),i.setXYZ(f+2,u.x,u.y,u.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let e=this.attributes.normal;for(let t=0,i=e.count;t<i;t++)sn.fromBufferAttribute(e,t),sn.normalize(),e.setXYZ(t,sn.x,sn.y,sn.z)}toNonIndexed(){function e(a,c){let l=a.array,u=a.itemSize,d=a.normalized,f=new l.constructor(c.length*u),h=0,g=0;for(let _=0,p=c.length;_<p;_++){a.isInterleavedBufferAttribute?h=c[_]*a.data.stride+a.offset:h=c[_]*u;for(let m=0;m<u;m++)f[g++]=l[h++]}return new ti(f,u,d)}if(this.index===null)return ke("BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let t=new n,i=this.index.array,r=this.attributes;for(let a in r){let c=r[a],l=e(c,i);t.setAttribute(a,l)}let o=this.morphAttributes;for(let a in o){let c=[],l=o[a];for(let u=0,d=l.length;u<d;u++){let f=l[u],h=e(f,i);c.push(h)}t.morphAttributes[a]=c}t.morphTargetsRelative=this.morphTargetsRelative;let s=this.groups;for(let a=0,c=s.length;a<c;a++){let l=s[a];t.addGroup(l.start,l.count,l.materialIndex)}return t}toJSON(){let e={metadata:{version:4.7,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(e.uuid=this.uuid,e.type=this.parameters!==void 0&&this._transformed===!0?"BufferGeometry":this.type,e.name=this.name,Object.keys(this.userData).length>0&&(e.userData=this.userData),this.parameters!==void 0&&this._transformed!==!0){let c=this.parameters;for(let l in c)c[l]!==void 0&&(e[l]=c[l]);return e}e.data={attributes:{}};let t=this.index;t!==null&&(e.data.index={type:t.array.constructor.name,array:Array.prototype.slice.call(t.array)});let i=this.attributes;for(let c in i){let l=i[c];e.data.attributes[c]=l.toJSON(e.data)}let r={},o=!1;for(let c in this.morphAttributes){let l=this.morphAttributes[c],u=[];for(let d=0,f=l.length;d<f;d++){let h=l[d];u.push(h.toJSON(e.data))}u.length>0&&(r[c]=u,o=!0)}o&&(e.data.morphAttributes=r,e.data.morphTargetsRelative=this.morphTargetsRelative);let s=this.groups;s.length>0&&(e.data.groups=JSON.parse(JSON.stringify(s)));let a=this.boundingSphere;return a!==null&&(e.data.boundingSphere=a.toJSON()),e}clone(){return new this.constructor().copy(this)}copy(e){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let t={};this.name=e.name;let i=e.index;i!==null&&this.setIndex(i.clone());let r=e.attributes;for(let l in r){let u=r[l];this.setAttribute(l,u.clone(t))}let o=e.morphAttributes;for(let l in o){let u=[],d=o[l];for(let f=0,h=d.length;f<h;f++)u.push(d[f].clone(t));this.morphAttributes[l]=u}this.morphTargetsRelative=e.morphTargetsRelative;let s=e.groups;for(let l=0,u=s.length;l<u;l++){let d=s[l];this.addGroup(d.start,d.count,d.materialIndex)}let a=e.boundingBox;a!==null&&(this.boundingBox=a.clone());let c=e.boundingSphere;return c!==null&&(this.boundingSphere=c.clone()),this.drawRange.start=e.drawRange.start,this.drawRange.count=e.drawRange.count,this.userData=e.userData,this._transformed=e._transformed,this}dispose(){this.dispatchEvent({type:"dispose"})}};var Sv=new F,dO=new F,fO=new Ve,Ui=class{constructor(e=new F(1,0,0),t=0){this.isPlane=!0,this.normal=e,this.constant=t}set(e,t){return this.normal.copy(e),this.constant=t,this}setComponents(e,t,i,r){return this.normal.set(e,t,i),this.constant=r,this}setFromNormalAndCoplanarPoint(e,t){return this.normal.copy(e),this.constant=-t.dot(this.normal),this}setFromCoplanarPoints(e,t,i){let r=Sv.subVectors(i,t).cross(dO.subVectors(e,t)).normalize();return this.setFromNormalAndCoplanarPoint(r,e),this}copy(e){return this.normal.copy(e.normal),this.constant=e.constant,this}normalize(){let e=1/this.normal.length();return this.normal.multiplyScalar(e),this.constant*=e,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(e){return this.normal.dot(e)+this.constant}distanceToSphere(e){return this.distanceToPoint(e.center)-e.radius}projectPoint(e,t){return t.copy(e).addScaledVector(this.normal,-this.distanceToPoint(e))}intersectLine(e,t,i=!0){let r=e.delta(Sv),o=this.normal.dot(r);if(o===0)return this.distanceToPoint(e.start)===0?t.copy(e.start):null;let s=-(e.start.dot(this.normal)+this.constant)/o;return i===!0&&(s<0||s>1)?null:t.copy(e.start).addScaledVector(r,s)}intersectsLine(e){let t=this.distanceToPoint(e.start),i=this.distanceToPoint(e.end);return t<0&&i>0||i<0&&t>0}intersectsBox(e){return e.intersectsPlane(this)}intersectsSphere(e){return e.intersectsPlane(this)}coplanarPoint(e){return e.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(e,t){let i=t||fO.getNormalMatrix(e),r=this.coplanarPoint(Sv).applyMatrix4(e),o=this.normal.applyMatrix3(i).normalize();return this.constant=-r.dot(o),this}translate(e){return this.constant-=e.dot(this.normal),this}equals(e){return e.normal.equals(this.normal)&&e.constant===this.constant}clone(){return new this.constructor().copy(this)}toJSON(){return{normal:this.normal.toArray(),constant:this.constant}}fromJSON(e){return this.normal.fromArray(e.normal),this.constant=e.constant,this}},hO=0,rr=class extends ir{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:hO++}),this.uuid=Wa(),this.name="",this.type="Material",this.blending=za,this.side=go,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=Uv,this.blendDst=Bv,this.blendEquation=ds,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new Ye(0,0,0),this.blendAlpha=0,this.depthFunc=Ca,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=fw,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=Zf,this.stencilZFail=Zf,this.stencilZPass=Zf,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.allowOverride=!0,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(e){this._alphaTest>0!=e>0&&this.version++,this._alphaTest=e}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(e){if(e!==void 0)for(let t in e){let i=e[t];if(i===void 0){ke(`Material: parameter '${t}' has value of undefined.`);continue}let r=this[t];if(r===void 0){ke(`Material: '${t}' is not a property of THREE.${this.type}.`);continue}r&&r.isColor?r.set(i):r&&r.isVector2&&i&&i.isVector2||r&&r.isEuler&&i&&i.isEuler||r&&r.isVector3&&i&&i.isVector3?r.copy(i):this[t]=i}}toJSON(e){let t=e===void 0||typeof e=="string";t&&(e={textures:{},images:{}});let i={metadata:{version:4.7,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,i.blending=this.blending,i.side=this.side,i.shadowSide=this.shadowSide,i.vertexColors=this.vertexColors,i.opacity=this.opacity,i.transparent=this.transparent,i.blendSrc=this.blendSrc,i.blendDst=this.blendDst,i.blendEquation=this.blendEquation,i.blendSrcAlpha=this.blendSrcAlpha,i.blendDstAlpha=this.blendDstAlpha,i.blendEquationAlpha=this.blendEquationAlpha,i.blendColor=this.blendColor.getHex(),i.blendAlpha=this.blendAlpha,i.depthFunc=this.depthFunc,i.depthTest=this.depthTest,i.depthWrite=this.depthWrite,i.colorWrite=this.colorWrite,i.clipIntersection=this.clipIntersection,i.clipShadows=this.clipShadows,i.stencilWriteMask=this.stencilWriteMask,i.stencilFunc=this.stencilFunc,i.stencilRef=this.stencilRef,i.stencilFuncMask=this.stencilFuncMask,i.stencilFail=this.stencilFail,i.stencilZFail=this.stencilZFail,i.stencilZPass=this.stencilZPass,i.stencilWrite=this.stencilWrite,i.polygonOffset=this.polygonOffset,i.polygonOffsetFactor=this.polygonOffsetFactor,i.polygonOffsetUnits=this.polygonOffsetUnits,i.dithering=this.dithering,i.alphaTest=this.alphaTest,i.alphaHash=this.alphaHash,i.alphaToCoverage=this.alphaToCoverage,i.premultipliedAlpha=this.premultipliedAlpha,i.forceSinglePass=this.forceSinglePass,i.allowOverride=this.allowOverride,i.visible=this.visible,i.toneMapped=this.toneMapped,i.name=this.name,this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity!==void 0&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.diffuseRoughness!==void 0&&(i.diffuseRoughness=this.diffuseRoughness),this.diffuseRoughnessMap&&this.diffuseRoughnessMap.isTexture&&(i.diffuseRoughnessMap=this.diffuseRoughnessMap.toJSON(e).uuid),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(e).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(e).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(e).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.sheenColorMap&&this.sheenColorMap.isTexture&&(i.sheenColorMap=this.sheenColorMap.toJSON(e).uuid),this.sheenRoughnessMap&&this.sheenRoughnessMap.isTexture&&(i.sheenRoughnessMap=this.sheenRoughnessMap.toJSON(e).uuid),this.dispersion!==void 0&&(i.dispersion=this.dispersion),this.retroreflectivity!==void 0&&(i.retroreflectivity=this.retroreflectivity),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessMinimum!==void 0&&(i.iridescenceThicknessMinimum=this.iridescenceThicknessMinimum),this.iridescenceThicknessMaximum!==void 0&&(i.iridescenceThicknessMaximum=this.iridescenceThicknessMaximum),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(e).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(e).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(e).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(e).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(e).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(e).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(e).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(e).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(e).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(e).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(e).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(e).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(e).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(e).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(e).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(e).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(e).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(e).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapRotation!==void 0&&(i.envMapRotation=this.envMapRotation.toArray()),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(e).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(e).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(e).uuid),this.attenuationDistance!==void 0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),Array.isArray(this.clippingPlanes)&&this.clippingPlanes.length>0&&(i.clippingPlanes=this.clippingPlanes.map(o=>o.toJSON())),this.rotation!==void 0&&(i.rotation=this.rotation),this.depthPacking!==void 0&&(i.depthPacking=this.depthPacking),this.linewidth!==void 0&&(i.linewidth=this.linewidth),this.linecap!==void 0&&(i.linecap=this.linecap),this.linejoin!==void 0&&(i.linejoin=this.linejoin),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.wireframe!==void 0&&(i.wireframe=this.wireframe),this.wireframeLinewidth!==void 0&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!==void 0&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!==void 0&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading!==void 0&&(i.flatShading=this.flatShading),this.fog!==void 0&&(i.fog=this.fog),Object.keys(this.userData).length>0&&(i.userData=this.userData);function r(o){let s=[];for(let a in o){let c=o[a];delete c.metadata,s.push(c)}return s}if(t){let o=r(e.textures),s=r(e.images);o.length>0&&(i.textures=o),s.length>0&&(i.images=s)}return i}fromJSON(e,t){if(e.uuid!==void 0&&(this.uuid=e.uuid),e.name!==void 0&&(this.name=e.name),e.color!==void 0&&this.color!==void 0&&this.color.setHex(e.color),e.roughness!==void 0&&(this.roughness=e.roughness),e.metalness!==void 0&&(this.metalness=e.metalness),e.sheen!==void 0&&(this.sheen=e.sheen),e.sheenColor!==void 0&&(this.sheenColor=new Ye().setHex(e.sheenColor)),e.sheenRoughness!==void 0&&(this.sheenRoughness=e.sheenRoughness),e.emissive!==void 0&&this.emissive!==void 0&&this.emissive.setHex(e.emissive),e.specular!==void 0&&this.specular!==void 0&&this.specular.setHex(e.specular),e.specularIntensity!==void 0&&(this.specularIntensity=e.specularIntensity),e.specularColor!==void 0&&this.specularColor!==void 0&&this.specularColor.setHex(e.specularColor),e.shininess!==void 0&&(this.shininess=e.shininess),e.clearcoat!==void 0&&(this.clearcoat=e.clearcoat),e.clearcoatRoughness!==void 0&&(this.clearcoatRoughness=e.clearcoatRoughness),e.diffuseRoughness!==void 0&&(this.diffuseRoughness=e.diffuseRoughness),e.dispersion!==void 0&&(this.dispersion=e.dispersion),e.retroreflectivity!==void 0&&(this.retroreflectivity=e.retroreflectivity),e.iridescence!==void 0&&(this.iridescence=e.iridescence),e.iridescenceIOR!==void 0&&(this.iridescenceIOR=e.iridescenceIOR),e.iridescenceThicknessMinimum!==void 0&&(this.iridescenceThicknessMinimum=e.iridescenceThicknessMinimum),e.iridescenceThicknessMaximum!==void 0&&(this.iridescenceThicknessMaximum=e.iridescenceThicknessMaximum),e.iridescenceThicknessRange!==void 0&&(this.iridescenceThicknessMinimum=e.iridescenceThicknessRange[0],this.iridescenceThicknessMaximum=e.iridescenceThicknessRange[1]),e.transmission!==void 0&&(this.transmission=e.transmission),e.thickness!==void 0&&(this.thickness=e.thickness),e.attenuationDistance!==void 0&&(this.attenuationDistance=e.attenuationDistance),e.attenuationColor!==void 0&&this.attenuationColor!==void 0&&this.attenuationColor.setHex(e.attenuationColor),e.anisotropy!==void 0&&(this.anisotropy=e.anisotropy),e.anisotropyRotation!==void 0&&(this.anisotropyRotation=e.anisotropyRotation),e.fog!==void 0&&(this.fog=e.fog),e.flatShading!==void 0&&(this.flatShading=e.flatShading),e.blending!==void 0&&(this.blending=e.blending),e.combine!==void 0&&(this.combine=e.combine),e.side!==void 0&&(this.side=e.side),e.shadowSide!==void 0&&(this.shadowSide=e.shadowSide),e.opacity!==void 0&&(this.opacity=e.opacity),e.transparent!==void 0&&(this.transparent=e.transparent),e.alphaTest!==void 0&&(this.alphaTest=e.alphaTest),e.alphaHash!==void 0&&(this.alphaHash=e.alphaHash),e.depthFunc!==void 0&&(this.depthFunc=e.depthFunc),e.depthTest!==void 0&&(this.depthTest=e.depthTest),e.depthWrite!==void 0&&(this.depthWrite=e.depthWrite),e.colorWrite!==void 0&&(this.colorWrite=e.colorWrite),e.clippingPlanes!==void 0&&(this.clippingPlanes=e.clippingPlanes.map(i=>new Ui().fromJSON(i))),e.clipIntersection!==void 0&&(this.clipIntersection=e.clipIntersection),e.clipShadows!==void 0&&(this.clipShadows=e.clipShadows),e.depthPacking!==void 0&&(this.depthPacking=e.depthPacking),e.blendSrc!==void 0&&(this.blendSrc=e.blendSrc),e.blendDst!==void 0&&(this.blendDst=e.blendDst),e.blendEquation!==void 0&&(this.blendEquation=e.blendEquation),e.blendSrcAlpha!==void 0&&(this.blendSrcAlpha=e.blendSrcAlpha),e.blendDstAlpha!==void 0&&(this.blendDstAlpha=e.blendDstAlpha),e.blendEquationAlpha!==void 0&&(this.blendEquationAlpha=e.blendEquationAlpha),e.blendColor!==void 0&&this.blendColor!==void 0&&this.blendColor.setHex(e.blendColor),e.blendAlpha!==void 0&&(this.blendAlpha=e.blendAlpha),e.stencilWriteMask!==void 0&&(this.stencilWriteMask=e.stencilWriteMask),e.stencilFunc!==void 0&&(this.stencilFunc=e.stencilFunc),e.stencilRef!==void 0&&(this.stencilRef=e.stencilRef),e.stencilFuncMask!==void 0&&(this.stencilFuncMask=e.stencilFuncMask),e.stencilFail!==void 0&&(this.stencilFail=e.stencilFail),e.stencilZFail!==void 0&&(this.stencilZFail=e.stencilZFail),e.stencilZPass!==void 0&&(this.stencilZPass=e.stencilZPass),e.stencilWrite!==void 0&&(this.stencilWrite=e.stencilWrite),e.wireframe!==void 0&&(this.wireframe=e.wireframe),e.wireframeLinewidth!==void 0&&(this.wireframeLinewidth=e.wireframeLinewidth),e.wireframeLinecap!==void 0&&(this.wireframeLinecap=e.wireframeLinecap),e.wireframeLinejoin!==void 0&&(this.wireframeLinejoin=e.wireframeLinejoin),e.rotation!==void 0&&(this.rotation=e.rotation),e.linewidth!==void 0&&(this.linewidth=e.linewidth),e.linecap!==void 0&&(this.linecap=e.linecap),e.linejoin!==void 0&&(this.linejoin=e.linejoin),e.dashSize!==void 0&&(this.dashSize=e.dashSize),e.gapSize!==void 0&&(this.gapSize=e.gapSize),e.scale!==void 0&&(this.scale=e.scale),e.polygonOffset!==void 0&&(this.polygonOffset=e.polygonOffset),e.polygonOffsetFactor!==void 0&&(this.polygonOffsetFactor=e.polygonOffsetFactor),e.polygonOffsetUnits!==void 0&&(this.polygonOffsetUnits=e.polygonOffsetUnits),e.dithering!==void 0&&(this.dithering=e.dithering),e.alphaToCoverage!==void 0&&(this.alphaToCoverage=e.alphaToCoverage),e.premultipliedAlpha!==void 0&&(this.premultipliedAlpha=e.premultipliedAlpha),e.forceSinglePass!==void 0&&(this.forceSinglePass=e.forceSinglePass),e.allowOverride!==void 0&&(this.allowOverride=e.allowOverride),e.visible!==void 0&&(this.visible=e.visible),e.toneMapped!==void 0&&(this.toneMapped=e.toneMapped),e.userData!==void 0&&(this.userData=e.userData),e.vertexColors!==void 0&&(typeof e.vertexColors=="number"?this.vertexColors=e.vertexColors>0:this.vertexColors=e.vertexColors),e.size!==void 0&&(this.size=e.size),e.sizeAttenuation!==void 0&&(this.sizeAttenuation=e.sizeAttenuation),e.map!==void 0&&(this.map=t[e.map]||null),e.matcap!==void 0&&(this.matcap=t[e.matcap]||null),e.alphaMap!==void 0&&(this.alphaMap=t[e.alphaMap]||null),e.bumpMap!==void 0&&(this.bumpMap=t[e.bumpMap]||null),e.bumpScale!==void 0&&(this.bumpScale=e.bumpScale),e.normalMap!==void 0&&(this.normalMap=t[e.normalMap]||null),e.normalMapType!==void 0&&(this.normalMapType=e.normalMapType),e.normalScale!==void 0){let i=e.normalScale;Array.isArray(i)===!1&&(i=[i,i]),this.normalScale=new et().fromArray(i)}return e.displacementMap!==void 0&&(this.displacementMap=t[e.displacementMap]||null),e.displacementScale!==void 0&&(this.displacementScale=e.displacementScale),e.displacementBias!==void 0&&(this.displacementBias=e.displacementBias),e.roughnessMap!==void 0&&(this.roughnessMap=t[e.roughnessMap]||null),e.metalnessMap!==void 0&&(this.metalnessMap=t[e.metalnessMap]||null),e.emissiveMap!==void 0&&(this.emissiveMap=t[e.emissiveMap]||null),e.emissiveIntensity!==void 0&&(this.emissiveIntensity=e.emissiveIntensity),e.specularMap!==void 0&&(this.specularMap=t[e.specularMap]||null),e.specularIntensityMap!==void 0&&(this.specularIntensityMap=t[e.specularIntensityMap]||null),e.specularColorMap!==void 0&&(this.specularColorMap=t[e.specularColorMap]||null),e.envMap!==void 0&&(this.envMap=t[e.envMap]||null),e.envMapRotation!==void 0&&this.envMapRotation.fromArray(e.envMapRotation),e.envMapIntensity!==void 0&&(this.envMapIntensity=e.envMapIntensity),e.reflectivity!==void 0&&(this.reflectivity=e.reflectivity),e.refractionRatio!==void 0&&(this.refractionRatio=e.refractionRatio),e.lightMap!==void 0&&(this.lightMap=t[e.lightMap]||null),e.lightMapIntensity!==void 0&&(this.lightMapIntensity=e.lightMapIntensity),e.aoMap!==void 0&&(this.aoMap=t[e.aoMap]||null),e.aoMapIntensity!==void 0&&(this.aoMapIntensity=e.aoMapIntensity),e.gradientMap!==void 0&&(this.gradientMap=t[e.gradientMap]||null),e.clearcoatMap!==void 0&&(this.clearcoatMap=t[e.clearcoatMap]||null),e.clearcoatRoughnessMap!==void 0&&(this.clearcoatRoughnessMap=t[e.clearcoatRoughnessMap]||null),e.clearcoatNormalMap!==void 0&&(this.clearcoatNormalMap=t[e.clearcoatNormalMap]||null),e.clearcoatNormalScale!==void 0&&(this.clearcoatNormalScale=new et().fromArray(e.clearcoatNormalScale)),e.diffuseRoughnessMap!==void 0&&(this.diffuseRoughnessMap=t[e.diffuseRoughnessMap]||null),e.iridescenceMap!==void 0&&(this.iridescenceMap=t[e.iridescenceMap]||null),e.iridescenceThicknessMap!==void 0&&(this.iridescenceThicknessMap=t[e.iridescenceThicknessMap]||null),e.transmissionMap!==void 0&&(this.transmissionMap=t[e.transmissionMap]||null),e.thicknessMap!==void 0&&(this.thicknessMap=t[e.thicknessMap]||null),e.anisotropyMap!==void 0&&(this.anisotropyMap=t[e.anisotropyMap]||null),e.sheenColorMap!==void 0&&(this.sheenColorMap=t[e.sheenColorMap]||null),e.sheenRoughnessMap!==void 0&&(this.sheenRoughnessMap=t[e.sheenRoughnessMap]||null),this}clone(){return new this.constructor().copy(this)}copy(e){this.name=e.name,this.blending=e.blending,this.side=e.side,this.vertexColors=e.vertexColors,this.opacity=e.opacity,this.transparent=e.transparent,this.blendSrc=e.blendSrc,this.blendDst=e.blendDst,this.blendEquation=e.blendEquation,this.blendSrcAlpha=e.blendSrcAlpha,this.blendDstAlpha=e.blendDstAlpha,this.blendEquationAlpha=e.blendEquationAlpha,this.blendColor.copy(e.blendColor),this.blendAlpha=e.blendAlpha,this.depthFunc=e.depthFunc,this.depthTest=e.depthTest,this.depthWrite=e.depthWrite,this.stencilWriteMask=e.stencilWriteMask,this.stencilFunc=e.stencilFunc,this.stencilRef=e.stencilRef,this.stencilFuncMask=e.stencilFuncMask,this.stencilFail=e.stencilFail,this.stencilZFail=e.stencilZFail,this.stencilZPass=e.stencilZPass,this.stencilWrite=e.stencilWrite;let t=e.clippingPlanes,i=null;if(t!==null){let r=t.length;i=new Array(r);for(let o=0;o!==r;++o)i[o]=t[o].clone()}return this.clippingPlanes=i,this.clipIntersection=e.clipIntersection,this.clipShadows=e.clipShadows,this.shadowSide=e.shadowSide,this.colorWrite=e.colorWrite,this.precision=e.precision,this.polygonOffset=e.polygonOffset,this.polygonOffsetFactor=e.polygonOffsetFactor,this.polygonOffsetUnits=e.polygonOffsetUnits,this.dithering=e.dithering,this.alphaTest=e.alphaTest,this.alphaHash=e.alphaHash,this.alphaToCoverage=e.alphaToCoverage,this.premultipliedAlpha=e.premultipliedAlpha,this.forceSinglePass=e.forceSinglePass,this.allowOverride=e.allowOverride,this.visible=e.visible,this.toneMapped=e.toneMapped,this.userData=JSON.parse(JSON.stringify(e.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(e){e===!0&&this.version++}};var Ar=new F,Ev=new F,Pf=new F,Of=new F,xl=class{constructor(e=new F,t=new F(0,0,-1)){this.origin=e,this.direction=t}set(e,t){return this.origin.copy(e),this.direction.copy(t),this}copy(e){return this.origin.copy(e.origin),this.direction.copy(e.direction),this}at(e,t){return t.copy(this.origin).addScaledVector(this.direction,e)}lookAt(e){return this.direction.copy(e).sub(this.origin).normalize(),this}recast(e){return this.origin.copy(this.at(e,Ar)),this}closestPointToPoint(e,t){t.subVectors(e,this.origin);let i=t.dot(this.direction);return i<0?t.copy(this.origin):t.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(e){return Math.sqrt(this.distanceSqToPoint(e))}distanceSqToPoint(e){let t=Ar.subVectors(e,this.origin).dot(this.direction);return t<0?this.origin.distanceToSquared(e):(Ar.copy(this.origin).addScaledVector(this.direction,t),Ar.distanceToSquared(e))}distanceSqToSegment(e,t,i,r){Ev.copy(e).add(t).multiplyScalar(.5),Pf.copy(t).sub(e).normalize(),Of.copy(this.origin).sub(Ev);let o=e.distanceTo(t)*.5,s=-this.direction.dot(Pf),a=Of.dot(this.direction),c=-Of.dot(Pf),l=Of.lengthSq(),u=Math.abs(1-s*s),d,f,h,g;if(u>0)if(d=s*c-a,f=s*a-c,g=o*u,d>=0)if(f>=-g)if(f<=g){let _=1/u;d*=_,f*=_,h=d*(d+s*f+2*a)+f*(s*d+f+2*c)+l}else f=o,d=Math.max(0,-(s*f+a)),h=-d*d+f*(f+2*c)+l;else f=-o,d=Math.max(0,-(s*f+a)),h=-d*d+f*(f+2*c)+l;else f<=-g?(d=Math.max(0,-(-s*o+a)),f=d>0?-o:Math.min(Math.max(-o,-c),o),h=-d*d+f*(f+2*c)+l):f<=g?(d=0,f=Math.min(Math.max(-o,-c),o),h=f*(f+2*c)+l):(d=Math.max(0,-(s*o+a)),f=d>0?o:Math.min(Math.max(-o,-c),o),h=-d*d+f*(f+2*c)+l);else f=s>0?-o:o,d=Math.max(0,-(s*f+a)),h=-d*d+f*(f+2*c)+l;return i&&i.copy(this.origin).addScaledVector(this.direction,d),r&&r.copy(Ev).addScaledVector(Pf,f),h}intersectSphere(e,t){if(e.radius<0)return null;Ar.subVectors(e.center,this.origin);let i=Ar.dot(this.direction),r=Ar.dot(Ar)-i*i,o=e.radius*e.radius;if(r>o)return null;let s=Math.sqrt(o-r),a=i-s,c=i+s;return c<0?null:a<0?this.at(c,t):this.at(a,t)}intersectsSphere(e){return e.radius<0?!1:this.distanceSqToPoint(e.center)<=e.radius*e.radius}distanceToPlane(e){let t=e.normal.dot(this.direction);if(t===0)return e.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(e.normal)+e.constant)/t;return i>=0?i:null}intersectPlane(e,t){let i=this.distanceToPlane(e);return i===null?null:this.at(i,t)}intersectsPlane(e){let t=e.distanceToPoint(this.origin);return t===0||e.normal.dot(this.direction)*t<0}intersectBox(e,t){let i,r,o,s,a,c,l=1/this.direction.x,u=1/this.direction.y,d=1/this.direction.z,f=this.origin;return l>=0?(i=(e.min.x-f.x)*l,r=(e.max.x-f.x)*l):(i=(e.max.x-f.x)*l,r=(e.min.x-f.x)*l),u>=0?(o=(e.min.y-f.y)*u,s=(e.max.y-f.y)*u):(o=(e.max.y-f.y)*u,s=(e.min.y-f.y)*u),i>s||o>r||((o>i||isNaN(i))&&(i=o),(s<r||isNaN(r))&&(r=s),d>=0?(a=(e.min.z-f.z)*d,c=(e.max.z-f.z)*d):(a=(e.max.z-f.z)*d,c=(e.min.z-f.z)*d),i>c||a>r)||((a>i||i!==i)&&(i=a),(c<r||r!==r)&&(r=c),r<0)?null:this.at(i>=0?i:r,t)}intersectsBox(e){return this.intersectBox(e,Ar)!==null}intersectTriangle(e,t,i,r,o){let s=this.origin,a=this.direction,c=a.x,l=a.y,u=a.z,d=e.x-s.x,f=e.y-s.y,h=e.z-s.z,g=t.x-s.x,_=t.y-s.y,p=t.z-s.z,m=i.x-s.x,S=i.y-s.y,I=i.z-s.z,w=Math.abs(c),A=Math.abs(l),C=Math.abs(u),y,E,k,P,L,U,$,N,j,Z,G,se;if(w>=A&&w>=C?(k=c,U=d,j=g,se=m,c>=0?(y=l,E=u,P=f,L=h,$=_,N=p,Z=S,G=I):(y=u,E=l,P=h,L=f,$=p,N=_,Z=I,G=S)):A>=C?(k=l,U=f,j=_,se=S,l>=0?(y=u,E=c,P=h,L=d,$=p,N=g,Z=I,G=m):(y=c,E=u,P=d,L=h,$=g,N=p,Z=m,G=I)):(k=u,U=h,j=p,se=I,u>=0?(y=c,E=l,P=d,L=f,$=g,N=_,Z=m,G=S):(y=l,E=c,P=f,L=d,$=_,N=g,Z=S,G=m)),k===0)return null;let q=y/k,T=E/k,b=1/k,ee=P-q*U,le=L-T*U,H=$-q*j,te=N-T*j,ie=Z-q*se,re=G-T*se,ne=ie*te-re*H,be=ee*re-le*ie,$e=H*le-te*ee;if(r){if(ne<0||be<0||$e<0)return null}else if((ne<0||be<0||$e<0)&&(ne>0||be>0||$e>0))return null;let xe=ne+be+$e;if(xe===0)return null;let Le=b*(ne*U+be*j+$e*se);return(xe>0?Le<0:Le>0)?null:this.at(Le/xe,o)}applyMatrix4(e){return this.origin.applyMatrix4(e),this.direction.transformDirection(e),this}equals(e){return e.origin.equals(this.origin)&&e.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},ii=class extends rr{constructor(e){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new Ye(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new vi,this.combine=wh,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.specularMap=e.specularMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.combine=e.combine,this.reflectivity=e.reflectivity,this.refractionRatio=e.refractionRatio,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.fog=e.fog,this}},bb=new wt,os=new xl,Lf=new Nr,wb=new F,Ff=new F,kf=new F,Uf=new F,Mv=new F,Bf=new F,Tb=new F,Hf=new F,lt=class extends zt{constructor(e=new kn,t=new ii){super(),this.isMesh=!0,this.type="Mesh",this.geometry=e,this.material=t,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.count=1,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),e.morphTargetInfluences!==void 0?this.morphTargetInfluences=e.morphTargetInfluences.slice():this.morphTargetInfluences=void 0,e.morphTargetDictionary!==void 0?this.morphTargetDictionary=Object.assign({},e.morphTargetDictionary):this.morphTargetDictionary=void 0,this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let r=t[i[0]];if(r!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let o=0,s=r.length;o<s;o++){let a=r[o].name||String(o);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=o}}}}getVertexPosition(e,t){let i=this.geometry,r=i.attributes.position,o=i.morphAttributes.position,s=i.morphTargetsRelative;t.fromBufferAttribute(r,e);let a=this.morphTargetInfluences;if(o&&a){Bf.set(0,0,0);for(let c=0,l=o.length;c<l;c++){let u=a[c],d=o[c];u!==0&&(Mv.fromBufferAttribute(d,e),s?Bf.addScaledVector(Mv,u):Bf.addScaledVector(Mv.sub(t),u))}t.add(Bf)}return t}intersectsFrustum(e){return e.intersectsObject(this)}raycast(e,t){let i=this.geometry,r=this.material,o=this.matrixWorld;r!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),Lf.copy(i.boundingSphere),Lf.applyMatrix4(o),os.copy(e.ray).recast(e.near),!(Lf.containsPoint(os.origin)===!1&&(os.intersectSphere(Lf,wb)===null||os.origin.distanceToSquared(wb)>(e.far-e.near)**2))&&(bb.copy(o).invert(),os.copy(e.ray).applyMatrix4(bb),!(i.boundingBox!==null&&os.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(e,t,os)))}_computeIntersections(e,t,i){let r,o=this.geometry,s=this.material,a=o.index,c=o.attributes.position,l=o.attributes.uv,u=o.attributes.uv1,d=o.attributes.normal,f=o.groups,h=o.drawRange;if(a!==null)if(Array.isArray(s))for(let g=0,_=f.length;g<_;g++){let p=f[g],m=s[p.materialIndex],S=Math.max(p.start,h.start),I=Math.min(a.count,Math.min(p.start+p.count,h.start+h.count));for(let w=S,A=I;w<A;w+=3){let C=a.getX(w),y=a.getX(w+1),E=a.getX(w+2);r=Vf(this,m,e,i,l,u,d,C,y,E),r&&(r.faceIndex=Math.floor(w/3),r.face.materialIndex=p.materialIndex,t.push(r))}}else{let g=Math.max(0,h.start),_=Math.min(a.count,h.start+h.count);for(let p=g,m=_;p<m;p+=3){let S=a.getX(p),I=a.getX(p+1),w=a.getX(p+2);r=Vf(this,s,e,i,l,u,d,S,I,w),r&&(r.faceIndex=Math.floor(p/3),t.push(r))}}else if(c!==void 0)if(Array.isArray(s))for(let g=0,_=f.length;g<_;g++){let p=f[g],m=s[p.materialIndex],S=Math.max(p.start,h.start),I=Math.min(c.count,Math.min(p.start+p.count,h.start+h.count));for(let w=S,A=I;w<A;w+=3){let C=w,y=w+1,E=w+2;r=Vf(this,m,e,i,l,u,d,C,y,E),r&&(r.faceIndex=Math.floor(w/3),r.face.materialIndex=p.materialIndex,t.push(r))}}else{let g=Math.max(0,h.start),_=Math.min(c.count,h.start+h.count);for(let p=g,m=_;p<m;p+=3){let S=p,I=p+1,w=p+2;r=Vf(this,s,e,i,l,u,d,S,I,w),r&&(r.faceIndex=Math.floor(p/3),t.push(r))}}}};function pO(n,e,t,i,r,o,s,a){let c;if(e.side===xn?c=i.intersectTriangle(s,o,r,!0,a):c=i.intersectTriangle(r,o,s,e.side===go,a),c===null)return null;Hf.copy(a),Hf.applyMatrix4(n.matrixWorld);let l=t.ray.origin.distanceTo(Hf);return l<t.near||l>t.far?null:{distance:l,point:Hf.clone(),object:n}}function Vf(n,e,t,i,r,o,s,a,c,l){n.getVertexPosition(a,Ff),n.getVertexPosition(c,kf),n.getVertexPosition(l,Uf);let u=pO(n,e,t,i,Ff,kf,Uf,Tb);if(u){let d=new F;ao.getBarycoord(Tb,Ff,kf,Uf,d),r&&(u.uv=ao.getInterpolatedAttribute(r,a,c,l,d,new et)),o&&(u.uv1=ao.getInterpolatedAttribute(o,a,c,l,d,new et)),s&&(u.normal=ao.getInterpolatedAttribute(s,a,c,l,d,new F),u.normal.dot(i.direction)>0&&u.normal.multiplyScalar(-1));let f={a,b:c,c:l,normal:new F,materialIndex:0};ao.getNormal(Ff,kf,Uf,f.normal),u.face=f,u.barycoord=d}return u}var Sl=class extends ln{constructor(e=null,t=1,i=1,r,o,s,a,c,l=cn,u=cn,d,f){super(null,s,a,c,l,u,r,o,d,f),this.isDataTexture=!0,this.image={data:e,width:t,height:i},this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var El=class extends ti{constructor(e,t,i,r=1){super(e,t,i),this.isInstancedBufferAttribute=!0,this.meshPerAttribute=r}copy(e){return super.copy(e),this.meshPerAttribute=e.meshPerAttribute,this}toJSON(){let e=super.toJSON();return e.meshPerAttribute=this.meshPerAttribute,e.isInstancedBufferAttribute=!0,e}},Sa=new wt,Cb=new wt,zf=[],Ib=new Bi,mO=new wt,al=new lt,cl=new Nr,co=class extends lt{constructor(e,t,i){super(e,t),this.isInstancedMesh=!0,this.instanceMatrix=new El(new Float32Array(i*16),16),this.instanceColor=null,this.morphTexture=null,this.count=i,this.boundingBox=null,this.boundingSphere=null;for(let r=0;r<i;r++)this.setMatrixAt(r,mO)}computeBoundingBox(){let e=this.geometry,t=this.count;this.boundingBox===null&&(this.boundingBox=new Bi),e.boundingBox===null&&e.computeBoundingBox(),this.boundingBox.makeEmpty();for(let i=0;i<t;i++)this.getMatrixAt(i,Sa),Ib.copy(e.boundingBox).applyMatrix4(Sa),this.boundingBox.union(Ib)}computeBoundingSphere(){let e=this.geometry,t=this.count;this.boundingSphere===null&&(this.boundingSphere=new Nr),e.boundingSphere===null&&e.computeBoundingSphere(),this.boundingSphere.makeEmpty();for(let i=0;i<t;i++)this.getMatrixAt(i,Sa),cl.copy(e.boundingSphere).applyMatrix4(Sa),this.boundingSphere.union(cl)}copy(e,t){return super.copy(e,t),this.instanceMatrix.copy(e.instanceMatrix),this.morphTexture=e.morphTexture!==null?e.morphTexture.clone():null,this.instanceColor=e.instanceColor!==null?e.instanceColor.clone():null,this.count=e.count,this.boundingBox=e.boundingBox!==null?e.boundingBox.clone():null,this.boundingSphere=e.boundingSphere!==null?e.boundingSphere.clone():null,this}getColorAt(e,t){return this.instanceColor===null?t.setRGB(1,1,1):t.fromArray(this.instanceColor.array,e*3)}getMatrixAt(e,t){return t.fromArray(this.instanceMatrix.array,e*16)}getMorphAt(e,t){let i=t.morphTargetInfluences,r=this.morphTexture.source.data.data,o=i.length+1,s=e*o+1;for(let a=0;a<i.length;a++)i[a]=r[s+a]}raycast(e,t){let i=this.matrixWorld,r=this.count;if(al.geometry=this.geometry,al.material=this.material,al.material!==void 0&&(this.boundingSphere===null&&this.computeBoundingSphere(),cl.copy(this.boundingSphere),cl.applyMatrix4(i),e.ray.intersectsSphere(cl)!==!1))for(let o=0;o<r;o++){this.getMatrixAt(o,Sa),Cb.multiplyMatrices(i,Sa),al.matrixWorld=Cb,al.raycast(e,zf);for(let s=0,a=zf.length;s<a;s++){let c=zf[s];c.instanceId=o,c.object=this,t.push(c)}zf.length=0}}setColorAt(e,t){return this.instanceColor===null&&(this.instanceColor=new El(new Float32Array(this.instanceMatrix.count*3).fill(1),3)),t.toArray(this.instanceColor.array,e*3),this}setMatrixAt(e,t){return t.toArray(this.instanceMatrix.array,e*16),this}setMorphAt(e,t){let i=t.morphTargetInfluences,r=i.length+1;this.morphTexture===null&&(this.morphTexture=new Sl(new Float32Array(r*this.count),r,this.count,Nh,xi));let o=this.morphTexture.source.data.data,s=0;for(let l=0;l<i.length;l++)s+=i[l];let a=this.geometry.morphTargetsRelative?1:1-s,c=r*e;return o[c]=a,o.set(i,c+1),this}updateMorphTargets(){}dispose(){super.dispose(),this.instanceMatrix.dispose(),this.instanceColor!==null&&this.instanceColor.dispose(),this.morphTexture!==null&&(this.morphTexture.dispose(),this.morphTexture=null)}},ss=new Nr,gO=new et(.5,.5),Gf=new F,lo=class{constructor(e=new Ui,t=new Ui,i=new Ui,r=new Ui,o=new Ui,s=new Ui){this.planes=[e,t,i,r,o,s]}set(e,t,i,r,o,s){let a=this.planes;return a[0].copy(e),a[1].copy(t),a[2].copy(i),a[3].copy(r),a[4].copy(o),a[5].copy(s),this}copy(e){let t=this.planes;for(let i=0;i<6;i++)t[i].copy(e.planes[i]);return this}setFromProjectionMatrix(e,t=yi,i=!1){let r=this.planes,o=e.elements,s=o[0],a=o[1],c=o[2],l=o[3],u=o[4],d=o[5],f=o[6],h=o[7],g=o[8],_=o[9],p=o[10],m=o[11],S=o[12],I=o[13],w=o[14],A=o[15];if(r[0].setComponents(l-s,h-u,m-g,A-S).normalize(),r[1].setComponents(l+s,h+u,m+g,A+S).normalize(),r[2].setComponents(l+a,h+d,m+_,A+I).normalize(),r[3].setComponents(l-a,h-d,m-_,A-I).normalize(),i)r[4].setComponents(c,f,p,w).normalize(),r[5].setComponents(l-c,h-f,m-p,A-w).normalize();else if(r[4].setComponents(l-c,h-f,m-p,A-w).normalize(),t===yi)r[5].setComponents(l+c,h+f,m+p,A+w).normalize();else if(t===Aa)r[5].setComponents(c,f,p,w).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+t);return this}intersectsObject(e){if(e.boundingSphere!==void 0)e.boundingSphere===null&&e.computeBoundingSphere(),ss.copy(e.boundingSphere).applyMatrix4(e.matrixWorld);else{let t=e.geometry;t.boundingSphere===null&&t.computeBoundingSphere(),ss.copy(t.boundingSphere).applyMatrix4(e.matrixWorld)}return this.intersectsSphere(ss)}intersectsSprite(e){ss.center.set(0,0,0);let t=gO.distanceTo(e.center);return ss.radius=.7071067811865476+t,ss.applyMatrix4(e.matrixWorld),this.intersectsSphere(ss)}intersectsSphere(e){let t=this.planes,i=e.center,r=-e.radius;for(let o=0;o<6;o++)if(t[o].distanceToPoint(i)<r)return!1;return!0}intersectsBox(e){let t=this.planes;for(let i=0;i<6;i++){let r=t[i];if(Gf.x=r.normal.x>0?e.max.x:e.min.x,Gf.y=r.normal.y>0?e.max.y:e.min.y,Gf.z=r.normal.z>0?e.max.z:e.min.z,r.distanceToPoint(Gf)<0)return!1}return!0}containsPoint(e){let t=this.planes;for(let i=0;i<6;i++)if(t[i].distanceToPoint(e)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}},Ab=new wt,uh=class n{constructor(){this.coordinateSystem=yi,this._frustums=[],this._count=0}setFromArrayCamera(e){let t=e.cameras,i=this._frustums;for(let r=0;r<t.length;r++){let o=t[r];Ab.multiplyMatrices(o.projectionMatrix,o.matrixWorldInverse),i[r]===void 0&&(i[r]=new lo),i[r].setFromProjectionMatrix(Ab,o.coordinateSystem,o.reversedDepth)}return this._count=t.length,this}getFrustum(e){return this._frustums[e]}intersectsObject(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsObject(e))return!0;return!1}intersectsSprite(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsSprite(e))return!0;return!1}intersectsSphere(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsSphere(e))return!0;return!1}intersectsBox(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].intersectsBox(e))return!0;return!1}containsPoint(e){let t=this._frustums;for(let i=0;i<this._count;i++)if(t[i].containsPoint(e))return!0;return!1}copy(e){this.coordinateSystem=e.coordinateSystem;let t=this._frustums,i=e._frustums;for(let r=0;r<e._count;r++)t[r]===void 0&&(t[r]=new lo),t[r].copy(i[r]);return this._count=e._count,this}clone(){return new n().copy(this)}};var La=class extends rr{constructor(e){super(),this.isPointsMaterial=!0,this.type="PointsMaterial",this.color=new Ye(16777215),this.map=null,this.alphaMap=null,this.size=1,this.sizeAttenuation=!0,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.alphaMap=e.alphaMap,this.size=e.size,this.sizeAttenuation=e.sizeAttenuation,this.fog=e.fog,this}},Rb=new wt,Av=new xl,jf=new Nr,Wf=new F,cs=class extends zt{constructor(e=new kn,t=new La){super(),this.isPoints=!0,this.type="Points",this.geometry=e,this.material=t,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),e.morphTargetInfluences!==void 0?this.morphTargetInfluences=e.morphTargetInfluences.slice():this.morphTargetInfluences=void 0,e.morphTargetDictionary!==void 0?this.morphTargetDictionary=Object.assign({},e.morphTargetDictionary):this.morphTargetDictionary=void 0,this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}intersectsFrustum(e){return e.intersectsObject(this)}raycast(e,t){let i=this.geometry,r=this.matrixWorld,o=e.params.Points.threshold,s=i.drawRange;if(i.boundingSphere===null&&i.computeBoundingSphere(),jf.copy(i.boundingSphere),jf.applyMatrix4(r),jf.radius+=o,e.ray.intersectsSphere(jf)===!1)return;Rb.copy(r).invert(),Av.copy(e.ray).applyMatrix4(Rb);let a=o/((this.scale.x+this.scale.y+this.scale.z)/3),c=a*a,l=i.index,d=i.attributes.position;if(l!==null){let f=Math.max(0,s.start),h=Math.min(l.count,s.start+s.count);for(let g=f,_=h;g<_;g++){let p=l.getX(g);Wf.fromBufferAttribute(d,p),Db(Wf,p,c,r,e,t,this)}}else{let f=Math.max(0,s.start),h=Math.min(d.count,s.start+s.count);for(let g=f,_=h;g<_;g++)Wf.fromBufferAttribute(d,g),Db(Wf,g,c,r,e,t,this)}}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let r=t[i[0]];if(r!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let o=0,s=r.length;o<s;o++){let a=r[o].name||String(o);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=o}}}}};function Db(n,e,t,i,r,o,s){let a=Av.distanceSqToPoint(n);if(a<t){let c=new F;Av.closestPointToPoint(n,c),c.applyMatrix4(i);let l=r.ray.origin.distanceTo(c);if(l<r.near||l>r.far)return;o.push({distance:l,distanceToRay:Math.sqrt(a),point:c,index:e,face:null,faceIndex:null,barycoord:null,object:s})}}var Ml=class extends ln{constructor(e=[],t=fs,i,r,o,s,a,c,l,u){super(e,t,i,r,o,s,a,c,l,u),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(e){this.image=e}},bl=class extends ln{constructor(e,t,i,r,o,s,a,c,l){super(e,t,i,r,o,s,a,c,l),this.isCanvasTexture=!0,this.needsUpdate=!0}};var Pr=class extends ln{constructor(e,t,i=Vi,r,o,s,a=cn,c=cn,l,u=Dr,d=1){if(u!==Dr&&u!==Lr)throw new Error("THREE.DepthTexture: format must be either THREE.DepthFormat or THREE.DepthStencilFormat");let f={width:e,height:t,depth:d};super(f,r,o,s,a,c,u,i,l),this.isDepthTexture=!0,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(e){return super.copy(e),this.source=new Pa(Object.assign({},e.image)),this.compareFunction=e.compareFunction,this}toJSON(e){let t=super.toJSON(e);return t.compareFunction=this.compareFunction,t}},wl=class extends Pr{constructor(e,t=Vi,i=fs,r,o,s=cn,a=cn,c,l=Dr){let u={width:e,height:e,depth:1},d=[u,u,u,u,u,u];super(e,e,t,i,r,o,s,a,c,l),this.image=d,this.isCubeDepthTexture=!0,this.isCubeTexture=!0}get images(){return this.image}set images(e){this.image=e}},Tl=class extends ln{constructor(e=null){super(),this.sourceTexture=e,this.isExternalTexture=!0}copy(e){return super.copy(e),this.sourceTexture=e.sourceTexture,this}},qn=class n extends kn{constructor(e=1,t=1,i=1,r=1,o=1,s=1){super(),this.type="BoxGeometry",this.parameters={width:e,height:t,depth:i,widthSegments:r,heightSegments:o,depthSegments:s};let a=this;r=Math.floor(r),o=Math.floor(o),s=Math.floor(s);let c=[],l=[],u=[],d=[],f=0,h=0;g("z","y","x",-1,-1,i,t,e,s,o,0),g("z","y","x",1,-1,i,t,-e,s,o,1),g("x","z","y",1,1,e,i,t,r,s,2),g("x","z","y",1,-1,e,i,-t,r,s,3),g("x","y","z",1,-1,e,t,i,r,o,4),g("x","y","z",-1,-1,e,t,-i,r,o,5),this.setIndex(c),this.setAttribute("position",new Ot(l,3)),this.setAttribute("normal",new Ot(u,3)),this.setAttribute("uv",new Ot(d,2));function g(_,p,m,S,I,w,A,C,y,E,k){let P=w/y,L=A/E,U=w/2,$=A/2,N=C/2,j=y+1,Z=E+1,G=0,se=0,q=new F;for(let T=0;T<Z;T++){let b=T*L-$;for(let ee=0;ee<j;ee++){let le=ee*P-U;q[_]=le*S,q[p]=b*I,q[m]=N,l.push(q.x,q.y,q.z),q[_]=0,q[p]=0,q[m]=C>0?1:-1,u.push(q.x,q.y,q.z),d.push(ee/y),d.push(1-T/E),G+=1}}for(let T=0;T<E;T++)for(let b=0;b<y;b++){let ee=f+b+j*T,le=f+b+j*(T+1),H=f+(b+1)+j*(T+1),te=f+(b+1)+j*T;c.push(ee,le,te),c.push(le,H,te),se+=6}a.addGroup(h,se,k),h+=se,f+=G}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.depth,e.widthSegments,e.heightSegments,e.depthSegments)}};var Cl=class n extends kn{constructor(e=1,t=32,i=0,r=Math.PI*2){super(),this.type="CircleGeometry",this.parameters={radius:e,segments:t,thetaStart:i,thetaLength:r},t=Math.max(3,t);let o=[],s=[],a=[],c=[],l=new F,u=new et;s.push(0,0,0),a.push(0,0,1),c.push(.5,.5);for(let d=0,f=3;d<=t;d++,f+=3){let h=i+d/t*r;l.x=e*Math.cos(h),l.y=e*Math.sin(h),s.push(l.x,l.y,l.z),a.push(0,0,1),u.x=(s[f]/e+1)/2,u.y=(s[f+1]/e+1)/2,c.push(u.x,u.y)}for(let d=1;d<=t;d++)o.push(d,d+1,0);this.setIndex(o),this.setAttribute("position",new Ot(s,3)),this.setAttribute("normal",new Ot(a,3)),this.setAttribute("uv",new Ot(c,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radius,e.segments,e.thetaStart,e.thetaLength)}},Hi=class n extends kn{constructor(e=1,t=1,i=1,r=32,o=1,s=!1,a=0,c=Math.PI*2){super(),this.type="CylinderGeometry",this.parameters={radiusTop:e,radiusBottom:t,height:i,radialSegments:r,heightSegments:o,openEnded:s,thetaStart:a,thetaLength:c};let l=this;r=Math.floor(r),o=Math.floor(o);let u=[],d=[],f=[],h=[],g=0,_=[],p=i/2,m=0;S(),s===!1&&(e>0&&I(!0),t>0&&I(!1)),this.setIndex(u),this.setAttribute("position",new Ot(d,3)),this.setAttribute("normal",new Ot(f,3)),this.setAttribute("uv",new Ot(h,2));function S(){let w=new F,A=new F,C=0,y=(t-e)/i;for(let E=0;E<=o;E++){let k=[],P=E/o,L=P*(t-e)+e;for(let U=0;U<=r;U++){let $=U/r,N=$*c+a,j=Math.sin(N),Z=Math.cos(N);A.x=L*j,A.y=-P*i+p,A.z=L*Z,d.push(A.x,A.y,A.z),w.set(j,y,Z).normalize(),f.push(w.x,w.y,w.z),h.push($,1-P),k.push(g++)}_.push(k)}for(let E=0;E<r;E++)for(let k=0;k<o;k++){let P=_[k][E],L=_[k+1][E],U=_[k+1][E+1],$=_[k][E+1];(e>0||k!==0)&&(u.push(P,L,$),C+=3),(t>0||k!==o-1)&&(u.push(L,U,$),C+=3)}l.addGroup(m,C,0),m+=C}function I(w){let A=g,C=new et,y=new F,E=0,k=w===!0?e:t,P=w===!0?1:-1;for(let U=1;U<=r;U++)d.push(0,p*P,0),f.push(0,P,0),h.push(.5,.5),g++;let L=g;for(let U=0;U<=r;U++){let N=U/r*c+a,j=Math.cos(N),Z=Math.sin(N);y.x=k*Z,y.y=p*P,y.z=k*j,d.push(y.x,y.y,y.z),f.push(0,P,0),C.x=j*.5+.5,C.y=Z*.5*P+.5,h.push(C.x,C.y),g++}for(let U=0;U<r;U++){let $=A+U,N=L+U;w===!0?u.push(N,N+1,$):u.push(N+1,N,$),E+=3}l.addGroup(m,E,w===!0?1:2),m+=E}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radiusTop,e.radiusBottom,e.height,e.radialSegments,e.heightSegments,e.openEnded,e.thetaStart,e.thetaLength)}},Il=class n extends Hi{constructor(e=1,t=1,i=32,r=1,o=!1,s=0,a=Math.PI*2){super(0,e,t,i,r,o,s,a),this.type="ConeGeometry",this.parameters={radius:e,height:t,radialSegments:i,heightSegments:r,openEnded:o,thetaStart:s,thetaLength:a}}static fromJSON(e){return new n(e.radius,e.height,e.radialSegments,e.heightSegments,e.openEnded,e.thetaStart,e.thetaLength)}};var Yn=class n extends kn{constructor(e=1,t=1,i=1,r=1){super(),this.type="PlaneGeometry",this.parameters={width:e,height:t,widthSegments:i,heightSegments:r};let o=e/2,s=t/2,a=Math.floor(i),c=Math.floor(r),l=a+1,u=c+1,d=e/a,f=t/c,h=[],g=[],_=[],p=[];for(let m=0;m<u;m++){let S=m*f-s;for(let I=0;I<l;I++){let w=I*d-o;g.push(w,-S,0),_.push(0,0,1),p.push(I/a),p.push(1-m/c)}}for(let m=0;m<c;m++)for(let S=0;S<a;S++){let I=S+l*m,w=S+l*(m+1),A=S+1+l*(m+1),C=S+1+l*m;h.push(I,w,C),h.push(w,A,C)}this.setIndex(h),this.setAttribute("position",new Ot(g,3)),this.setAttribute("normal",new Ot(_,3)),this.setAttribute("uv",new Ot(p,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.widthSegments,e.heightSegments)}};var _i=class n extends kn{constructor(e=1,t=32,i=16,r=0,o=Math.PI*2,s=0,a=Math.PI){super(),this.type="SphereGeometry",this.parameters={radius:e,widthSegments:t,heightSegments:i,phiStart:r,phiLength:o,thetaStart:s,thetaLength:a},t=Math.max(3,Math.floor(t)),i=Math.max(2,Math.floor(i));let c=Math.min(s+a,Math.PI),l=0,u=[],d=new F,f=new F,h=[],g=[],_=[],p=[];for(let m=0;m<=i;m++){let S=[],I=m/i,w=s+I*a,A=e*Math.cos(w),C=Math.sqrt(e*e-A*A),y=0;m===0&&s===0?y=.5/t:m===i&&c===Math.PI&&(y=-.5/t);for(let E=0;E<=t;E++){let k=E/t,P=r+k*o;d.x=-C*Math.cos(P),d.y=A,d.z=C*Math.sin(P),g.push(d.x,d.y,d.z),f.copy(d).normalize(),_.push(f.x,f.y,f.z),p.push(k+y,1-I),S.push(l++)}u.push(S)}for(let m=0;m<i;m++)for(let S=0;S<t;S++){let I=u[m][S+1],w=u[m][S],A=u[m+1][S],C=u[m+1][S+1];(m!==0||s>0)&&h.push(I,w,C),(m!==i-1||c<Math.PI)&&h.push(w,A,C)}this.setIndex(h),this.setAttribute("position",new Ot(g,3)),this.setAttribute("normal",new Ot(_,3)),this.setAttribute("uv",new Ot(p,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radius,e.widthSegments,e.heightSegments,e.phiStart,e.phiLength,e.thetaStart,e.thetaLength)}};var uo=class n extends kn{constructor(e=1,t=.4,i=12,r=48,o=Math.PI*2,s=0,a=Math.PI*2){super(),this.type="TorusGeometry",this.parameters={radius:e,tube:t,radialSegments:i,tubularSegments:r,arc:o,thetaStart:s,thetaLength:a},i=Math.floor(i),r=Math.floor(r);let c=[],l=[],u=[],d=[],f=new F,h=new F,g=new F;for(let _=0;_<=i;_++){let p=s+_/i*a;for(let m=0;m<=r;m++){let S=m/r*o;h.x=(e+t*Math.cos(p))*Math.cos(S),h.y=(e+t*Math.cos(p))*Math.sin(S),h.z=t*Math.sin(p),l.push(h.x,h.y,h.z),f.x=e*Math.cos(S),f.y=e*Math.sin(S),g.subVectors(h,f).normalize(),u.push(g.x,g.y,g.z),d.push(m/r),d.push(_/i)}}for(let _=1;_<=i;_++)for(let p=1;p<=r;p++){let m=(r+1)*_+p-1,S=(r+1)*(_-1)+p-1,I=(r+1)*(_-1)+p,w=(r+1)*_+p;c.push(m,S,w),c.push(S,I,w)}this.setIndex(c),this.setAttribute("position",new Ot(l,3)),this.setAttribute("normal",new Ot(u,3)),this.setAttribute("uv",new Ot(d,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.radius,e.tube,e.radialSegments,e.tubularSegments,e.arc,e.thetaStart,e.thetaLength)}};function ps(n){let e={};for(let t in n){e[t]={};for(let i in n[t]){let r=n[t][i];if(Nb(r))r.isRenderTargetTexture?(ke("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),e[t][i]=null):e[t][i]=r.clone();else if(Array.isArray(r))if(Nb(r[0])){let o=[];for(let s=0,a=r.length;s<a;s++)o[s]=r[s].clone();e[t][i]=o}else e[t][i]=r.slice();else e[t][i]=r}}return e}function An(n){let e={};for(let t=0;t<n.length;t++){let i=ps(n[t]);for(let r in i)e[r]=i[r]}return e}function Nb(n){return n&&(n.isColor||n.isMatrix3||n.isMatrix4||n.isVector2||n.isVector3||n.isVector4||n.isTexture||n.isQuaternion)}function yO(n){let e=[];for(let t=0;t<n.length;t++)e.push(n[t].clone());return e}function c0(n){let e=n.getRenderTarget();return e===null?n.outputColorSpace:e.isXRRenderTarget===!0?e.texture.colorSpace:st.workingColorSpace}var Tw={clone:ps,merge:An},vO=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,_O=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,or=class extends rr{constructor(e){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=vO,this.fragmentShader=_O,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={clipCullDistance:!1,multiDraw:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,e!==void 0&&this.setValues(e)}copy(e){return super.copy(e),this.fragmentShader=e.fragmentShader,this.vertexShader=e.vertexShader,this.uniforms=ps(e.uniforms),this.uniformsGroups=yO(e.uniformsGroups),this.defines=Object.assign({},e.defines),this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.fog=e.fog,this.lights=e.lights,this.clipping=e.clipping,this.extensions=Object.assign({},e.extensions),this.glslVersion=e.glslVersion,this.defaultAttributeValues=Object.assign({},e.defaultAttributeValues),this.index0AttributeName=e.index0AttributeName,this.uniformsNeedUpdate=e.uniformsNeedUpdate,this}toJSON(e){let t=super.toJSON(e);t.glslVersion=this.glslVersion,t.uniforms={};for(let r in this.uniforms){let s=this.uniforms[r].value;s&&s.isTexture?t.uniforms[r]={type:"t",value:s.toJSON(e).uuid}:s&&s.isColor?t.uniforms[r]={type:"c",value:s.getHex()}:s&&s.isVector2?t.uniforms[r]={type:"v2",value:s.toArray()}:s&&s.isVector3?t.uniforms[r]={type:"v3",value:s.toArray()}:s&&s.isVector4?t.uniforms[r]={type:"v4",value:s.toArray()}:s&&s.isMatrix3?t.uniforms[r]={type:"m3",value:s.toArray()}:s&&s.isMatrix4?t.uniforms[r]={type:"m4",value:s.toArray()}:t.uniforms[r]={value:s}}Object.keys(this.defines).length>0&&(t.defines=this.defines),t.vertexShader=this.vertexShader,t.fragmentShader=this.fragmentShader,t.lights=this.lights,t.clipping=this.clipping;let i={};for(let r in this.extensions)this.extensions[r]===!0&&(i[r]=!0);return Object.keys(i).length>0&&(t.extensions=i),t}fromJSON(e,t){if(super.fromJSON(e,t),e.uniforms!==void 0)for(let i in e.uniforms){let r=e.uniforms[i];switch(this.uniforms[i]={},r.type){case"t":this.uniforms[i].value=t[r.value]||null;break;case"c":this.uniforms[i].value=new Ye().setHex(r.value);break;case"v2":this.uniforms[i].value=new et().fromArray(r.value);break;case"v3":this.uniforms[i].value=new F().fromArray(r.value);break;case"v4":this.uniforms[i].value=new Lt().fromArray(r.value);break;case"m3":this.uniforms[i].value=new Ve().fromArray(r.value);break;case"m4":this.uniforms[i].value=new wt().fromArray(r.value);break;default:this.uniforms[i].value=r.value}}if(e.defines!==void 0&&(this.defines=e.defines),e.vertexShader!==void 0&&(this.vertexShader=e.vertexShader),e.fragmentShader!==void 0&&(this.fragmentShader=e.fragmentShader),e.glslVersion!==void 0&&(this.glslVersion=e.glslVersion),e.extensions!==void 0)for(let i in e.extensions)this.extensions[i]=e.extensions[i];return e.lights!==void 0&&(this.lights=e.lights),e.clipping!==void 0&&(this.clipping=e.clipping),this}},dh=class extends or{constructor(e){super(e),this.isRawShaderMaterial=!0,this.type="RawShaderMaterial"}},ri=class extends rr{constructor(e){super(),this.isMeshStandardMaterial=!0,this.type="MeshStandardMaterial",this.defines={STANDARD:""},this.color=new Ye(16777215),this.roughness=1,this.metalness=0,this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new Ye(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Gl,this.normalScale=new et(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.roughnessMap=null,this.metalnessMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new vi,this.envMapIntensity=1,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.defines={STANDARD:""},this.color.copy(e.color),this.roughness=e.roughness,this.metalness=e.metalness,this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.emissive.copy(e.emissive),this.emissiveMap=e.emissiveMap,this.emissiveIntensity=e.emissiveIntensity,this.bumpMap=e.bumpMap,this.bumpScale=e.bumpScale,this.normalMap=e.normalMap,this.normalMapType=e.normalMapType,this.normalScale.copy(e.normalScale),this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.roughnessMap=e.roughnessMap,this.metalnessMap=e.metalnessMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.envMapIntensity=e.envMapIntensity,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.flatShading=e.flatShading,this.fog=e.fog,this}};var Al=class extends rr{constructor(e){super(),this.isMeshLambertMaterial=!0,this.type="MeshLambertMaterial",this.color=new Ye(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new Ye(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Gl,this.normalScale=new et(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new vi,this.combine=wh,this.reflectivity=1,this.envMapIntensity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.emissive.copy(e.emissive),this.emissiveMap=e.emissiveMap,this.emissiveIntensity=e.emissiveIntensity,this.bumpMap=e.bumpMap,this.bumpScale=e.bumpScale,this.normalMap=e.normalMap,this.normalMapType=e.normalMapType,this.normalScale.copy(e.normalScale),this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.specularMap=e.specularMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.combine=e.combine,this.reflectivity=e.reflectivity,this.envMapIntensity=e.envMapIntensity,this.refractionRatio=e.refractionRatio,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.flatShading=e.flatShading,this.fog=e.fog,this}},fh=class extends rr{constructor(e){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=uw,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(e)}copy(e){return super.copy(e),this.depthPacking=e.depthPacking,this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this}},hh=class extends rr{constructor(e){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(e)}copy(e){return super.copy(e),this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this}};function Ea(n,e){return!n||n.constructor===e?n:typeof e.BYTES_PER_ELEMENT=="number"?new e(n):Array.prototype.slice.call(n)}function $f(n){return n!==void 0&&n.inTangents!==void 0&&n.outTangents!==void 0}var fo=class{constructor(e,t,i,r){this.parameterPositions=e,this._cachedIndex=0,this.resultBuffer=r!==void 0?r:new t.constructor(i),this.sampleValues=t,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(e){let t=this.parameterPositions,i=this._cachedIndex,r=t[i],o=t[i-1];n:{e:{let s;t:{i:if(!(e<r)){for(let a=i+2;;){if(r===void 0){if(e<o)break i;return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(o=r,r=t[++i],e<r)break e}s=t.length;break t}if(!(e>=o)){let a=t[1];e<a&&(i=2,o=a);for(let c=i-2;;){if(o===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===c)break;if(r=o,o=t[--i-1],e>=o)break e}s=i,i=0;break t}break n}for(;i<s;){let a=i+s>>>1;e<t[a]?s=a:i=a+1}if(r=t[i],o=t[i-1],o===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(r===void 0)return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,o,r)}return this.interpolate_(i,o,e,r)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(e){let t=this.resultBuffer,i=this.sampleValues,r=this.valueSize,o=e*r;for(let s=0;s!==r;++s)t[s]=i[o+s];return t}interpolate_(){throw new Error("THREE.Interpolant: Call to abstract method.")}intervalChanged_(){}},ph=class extends fo{constructor(e,t,i,r){super(e,t,i,r),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:Tv,endingEnd:Tv}}intervalChanged_(e,t,i){let r=this.parameterPositions,o=e-2,s=e+1,a=r[o],c=r[s];if(a===void 0)switch(this.getSettings_().endingStart){case Cv:o=e,a=2*t-i;break;case Iv:o=r.length-2,a=t+r[o]-r[o+1];break;default:o=e,a=i}if(c===void 0)switch(this.getSettings_().endingEnd){case Cv:s=e,c=2*i-t;break;case Iv:s=1,c=i+r[1]-r[0];break;default:s=e-1,c=t}let l=(i-t)*.5,u=this.valueSize;this._weightPrev=l/(t-a),this._weightNext=l/(c-i),this._offsetPrev=o*u,this._offsetNext=s*u}interpolate_(e,t,i,r){let o=this.resultBuffer,s=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=this._offsetPrev,d=this._offsetNext,f=this._weightPrev,h=this._weightNext,g=(i-t)/(r-t),_=g*g,p=_*g,m=-f*p+2*f*_-f*g,S=(1+f)*p+(-1.5-2*f)*_+(-.5+f)*g+1,I=(-1-h)*p+(1.5+h)*_+.5*g,w=h*p-h*_;for(let A=0;A!==a;++A)o[A]=m*s[u+A]+S*s[l+A]+I*s[c+A]+w*s[d+A];return o}},mh=class extends fo{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let o=this.resultBuffer,s=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=(i-t)/(r-t),d=1-u;for(let f=0;f!==a;++f)o[f]=s[l+f]*d+s[c+f]*u;return o}},gh=class extends fo{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e){return this.copySampleValue_(e-1)}},yh=class extends fo{interpolate_(e,t,i,r){let o=this.resultBuffer,s=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=this.inTangents,d=this.outTangents;if(!u||!d){let g=(i-t)/(r-t),_=1-g;for(let p=0;p!==a;++p)o[p]=s[l+p]*_+s[c+p]*g;return o}let f=a*2,h=e-1;for(let g=0;g!==a;++g){let _=s[l+g],p=s[c+g],m=h*f+g*2,S=d[m],I=d[m+1],w=e*f+g*2,A=u[w],C=u[w+1],y=SO(i,t,S,A,r);o[g]=Cw(y,_,I,C,p)}return o}};function Cw(n,e,t,i,r){let o=1-n;return o*o*o*e+3*o*o*n*t+3*o*n*n*i+n*n*n*r}function xO(n,e,t,i,r){let o=1-n;return 3*o*o*(t-e)+6*o*n*(i-t)+3*n*n*(r-i)}function SO(n,e,t,i,r){let o=(n-e)/(r-e);for(let s=0;s<8;s++){let a=Cw(o,e,t,i,r)-n;if(Math.abs(a)<1e-10)break;let c=xO(o,e,t,i,r);if(Math.abs(c)<1e-10)break;o=Math.max(0,Math.min(1,o-a/c))}return o}var oi=class{constructor(e,t,i,r){if(e===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(t===void 0||t.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+e);this.name=e,this.times=Ea(t,this.TimeBufferType),this.values=Ea(i,this.ValueBufferType),this.setInterpolation(r||this.DefaultInterpolation)}static toJSON(e){let t=e.constructor,i;if(t.toJSON!==this.toJSON)i=t.toJSON(e);else{i={name:e.name,times:Ea(e.times,Array),values:Ea(e.values,Array)};let r=e.getInterpolation();r!==e.DefaultInterpolation&&(i.interpolation=r),$f(e.settings)&&(i.settings={inTangents:Ea(e.settings.inTangents,Array),outTangents:Ea(e.settings.outTangents,Array)})}return i.type=e.ValueTypeName,i}InterpolantFactoryMethodDiscrete(e){return new gh(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodLinear(e){return new mh(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodSmooth(e){return new ph(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodBezier(e){let t=new yh(this.times,this.values,this.getValueSize(),e);return this.settings&&(t.inTangents=this.settings.inTangents,t.outTangents=this.settings.outTangents),t}setInterpolation(e){let t;switch(e){case fl:t=this.InterpolantFactoryMethodDiscrete;break;case sh:t=this.InterpolantFactoryMethodLinear;break;case Xf:t=this.InterpolantFactoryMethodSmooth;break;case wv:t=this.InterpolantFactoryMethodBezier;break}if(t===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(e!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return ke("KeyframeTrack:",i),this}return this.createInterpolant=t,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return fl;case this.InterpolantFactoryMethodLinear:return sh;case this.InterpolantFactoryMethodSmooth:return Xf;case this.InterpolantFactoryMethodBezier:return wv}}getValueSize(){return this.values.length/this.times.length}shift(e){if(e!==0){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]+=e;$f(this.settings)&&(Pb(this.settings.inTangents,e),Pb(this.settings.outTangents,e))}return this}scale(e){if(e!==1){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]*=e;$f(this.settings)&&(Ob(this.settings.inTangents,e),Ob(this.settings.outTangents,e))}return this}trim(e,t){let i=this.times,r=i.length,o=0,s=r-1;for(;o!==r&&i[o]<e;)++o;for(;s!==-1&&i[s]>t;)--s;if(++s,o!==0||s!==r){o>=s&&(s=Math.max(s,1),o=s-1);let a=this.getValueSize();this.times=i.slice(o,s),this.values=this.values.slice(o*a,s*a)}return this}validate(){let e=!0,t=this.getValueSize();t-Math.floor(t)!==0&&(He("KeyframeTrack: Invalid value size in track.",this),e=!1);let i=this.times,r=this.values,o=i.length;o===0&&(He("KeyframeTrack: Track is empty.",this),e=!1);let s=null;for(let a=0;a!==o;a++){let c=i[a];if(typeof c=="number"&&isNaN(c)){He("KeyframeTrack: Time is not a valid number.",this,a,c),e=!1;break}if(s!==null&&s>c){He("KeyframeTrack: Out of order keys.",this,a,c,s),e=!1;break}s=c}if(r!==void 0&&FP(r))for(let a=0,c=r.length;a!==c;++a){let l=r[a];if(isNaN(l)){He("KeyframeTrack: Value is not a valid number.",this,a,l),e=!1;break}}return e}optimize(){let e=this.times.slice(),t=this.values.slice(),i=this.getValueSize(),r=this.getInterpolation()===Xf,o=e.length-1,s=1;for(let a=1;a<o;++a){let c=!1,l=e[a],u=e[a+1];if(l!==u&&(a!==1||l!==e[0]))if(r)c=!0;else{let d=a*i,f=d-i,h=d+i;for(let g=0;g!==i;++g){let _=t[d+g];if(_!==t[f+g]||_!==t[h+g]){c=!0;break}}}if(c){if(a!==s){e[s]=e[a];let d=a*i,f=s*i;for(let h=0;h!==i;++h)t[f+h]=t[d+h]}++s}}if(o>0){e[s]=e[o];for(let a=o*i,c=s*i,l=0;l!==i;++l)t[c+l]=t[a+l];++s}return s!==e.length?(this.times=e.slice(0,s),this.values=t.slice(0,s*i)):(this.times=e,this.values=t),this}clone(){let e=this.times.slice(),t=this.values.slice(),i=this.constructor,r=new i(this.name,e,t);return r.createInterpolant=this.createInterpolant,$f(this.settings)&&(r.settings={inTangents:this.settings.inTangents.slice(),outTangents:this.settings.outTangents.slice()}),r}};function Pb(n,e){for(let t=0,i=n.length;t!==i;t+=2)n[t]+=e}function Ob(n,e){for(let t=0,i=n.length;t!==i;t+=2)n[t]*=e}oi.prototype.ValueTypeName="";oi.prototype.TimeBufferType=Float32Array;oi.prototype.ValueBufferType=Float32Array;oi.prototype.DefaultInterpolation=sh;var ho=class extends oi{constructor(e,t,i){super(e,t,i)}};ho.prototype.ValueTypeName="bool";ho.prototype.ValueBufferType=Array;ho.prototype.DefaultInterpolation=fl;ho.prototype.InterpolantFactoryMethodLinear=void 0;ho.prototype.InterpolantFactoryMethodSmooth=void 0;var vh=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}};vh.prototype.ValueTypeName="color";var _h=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}};_h.prototype.ValueTypeName="number";var xh=class extends fo{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let o=this.resultBuffer,s=this.sampleValues,a=this.valueSize,c=(i-t)/(r-t),l=e*a;for(let u=l+a;l!==u;l+=4)$n.slerpFlat(o,0,s,l-a,s,l,c);return o}},Rl=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}InterpolantFactoryMethodLinear(e){return new xh(this.times,this.values,this.getValueSize(),e)}};Rl.prototype.ValueTypeName="quaternion";Rl.prototype.InterpolantFactoryMethodSmooth=void 0;var po=class extends oi{constructor(e,t,i){super(e,t,i)}};po.prototype.ValueTypeName="string";po.prototype.ValueBufferType=Array;po.prototype.DefaultInterpolation=fl;po.prototype.InterpolantFactoryMethodLinear=void 0;po.prototype.InterpolantFactoryMethodSmooth=void 0;var Sh=class extends oi{constructor(e,t,i,r){super(e,t,i,r)}};Sh.prototype.ValueTypeName="vector";var Kf={enabled:!1,files:{},add:function(n,e){this.enabled!==!1&&(Lb(n)||(this.files[n]=e))},get:function(n){if(this.enabled!==!1&&!Lb(n))return this.files[n]},remove:function(n){delete this.files[n]},clear:function(){this.files={}}};function Lb(n){try{let e=n.slice(n.indexOf(":")+1);return new URL(e).protocol==="blob:"}catch{return!1}}var Eh=class{constructor(e,t,i){let r=this,o=!1,s=0,a=0,c,l=[];this.onStart=void 0,this.onLoad=e,this.onProgress=t,this.onError=i,this._abortController=null,this.itemStart=function(u){a++,o===!1&&r.onStart!==void 0&&r.onStart(u,s,a),o=!0},this.itemEnd=function(u){s++,r.onProgress!==void 0&&r.onProgress(u,s,a),s===a&&(o=!1,r.onLoad!==void 0&&r.onLoad())},this.itemError=function(u){r.onError!==void 0&&r.onError(u)},this.resolveURL=function(u){return u=u.normalize("NFC"),c?c(u):u},this.setURLModifier=function(u){return c=u,this},this.addHandler=function(u,d){return l.push(u,d),this},this.removeHandler=function(u){let d=l.indexOf(u);return d!==-1&&l.splice(d,2),this},this.getHandler=function(u){for(let d=0,f=l.length;d<f;d+=2){let h=l[d],g=l[d+1];if(h.global&&(h.lastIndex=0),h.test(u))return g}return null},this.abort=function(){return this.abortController.abort(),this._abortController=null,this}}get abortController(){return this._abortController||(this._abortController=new AbortController),this._abortController}},Iw=new Eh,Fa=class{constructor(e){this.manager=e!==void 0?e:Iw,this.crossOrigin="anonymous",this.withCredentials=!1,this.path="",this.resourcePath="",this.requestHeader={},this.priority="auto",this.cache="default",typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}load(){}loadAsync(e,t){let i=this;return new Promise(function(r,o){i.load(e,r,t,o)})}parse(){}setCrossOrigin(e){return this.crossOrigin=e,this}setWithCredentials(e){return this.withCredentials=e,this}setPath(e){return this.path=e,this}setResourcePath(e){return this.resourcePath=e,this}setRequestHeader(e){return this.requestHeader=e,this}setPriority(e){return this.priority=e,this}setCache(e){return this.cache=e,this}abort(){return this}};Fa.DEFAULT_MATERIAL_NAME="__DEFAULT";var Ma=new WeakMap,Mh=class extends Fa{constructor(e){super(e)}load(e,t,i,r){this.path!==void 0&&(e=this.path+e),e=this.manager.resolveURL(e);let o=this,s=Kf.get(`image:${e}`);if(s!==void 0){if(s.complete===!0)o.manager.itemStart(e),setTimeout(function(){t&&t(s),o.manager.itemEnd(e)},0);else{let d=Ma.get(s);d===void 0&&(d=[],Ma.set(s,d)),d.push({onLoad:t,onError:r})}return s}let a=Ra("img");function c(){u(),t&&t(this);let d=Ma.get(this)||[];for(let f=0;f<d.length;f++){let h=d[f];h.onLoad&&h.onLoad(this)}Ma.delete(this),o.manager.itemEnd(e)}function l(d){u(),r&&r(d),Kf.remove(`image:${e}`);let f=Ma.get(this)||[];for(let h=0;h<f.length;h++){let g=f[h];g.onError&&g.onError(d)}Ma.delete(this),o.manager.itemError(e),o.manager.itemEnd(e)}function u(){a.removeEventListener("load",c,!1),a.removeEventListener("error",l,!1)}return a.addEventListener("load",c,!1),a.addEventListener("error",l,!1),e.slice(0,5)!=="data:"&&this.crossOrigin!==void 0&&(a.crossOrigin=this.crossOrigin),Kf.add(`image:${e}`,a),o.manager.itemStart(e),a.fetchPriority=this.priority,a.src=e,a}};var ka=class extends Fa{constructor(e){super(e)}load(e,t,i,r){let o=new ln,s=new Mh(this.manager);return s.setPriority(this.priority),s.setCache(this.cache),s.setCrossOrigin(this.crossOrigin),s.setPath(this.path),s.load(e,function(a){o.image=a,o.needsUpdate=!0,t!==void 0&&t(o)},i,r),o}},Ua=class extends zt{static registerNode(e){this.prototype._lightNode=e}constructor(e,t=1){super(),this.isLight=!0,this.type="Light",this.color=new Ye(e),this.intensity=t}copy(e,t){return super.copy(e,t),this.color.copy(e.color),this.intensity=e.intensity,this}toJSON(e){let t=super.toJSON(e);return t.object.color=this.color.getHex(),t.object.intensity=this.intensity,t}},Dl=class extends Ua{constructor(e,t,i){super(e,i),this.isHemisphereLight=!0,this.type="HemisphereLight",this.position.copy(zt.DEFAULT_UP),this.updateMatrix(),this.groundColor=new Ye(t)}copy(e,t){return super.copy(e,t),this.groundColor.copy(e.groundColor),this}toJSON(e){let t=super.toJSON(e);return t.object.groundColor=this.groundColor.getHex(),t}},bv=new wt,Fb=new F,kb=new F,Nl=class{constructor(e){this.camera=e,this.intensity=1,this.bias=0,this.biasNode=null,this.normalBias=0,this.radius=1,this.blurSamples=8,this.mapSize=new et(512,512),this.mapType=Xn,this.map=null,this.mapPass=null,this.matrix=new wt,this.autoUpdate=!0,this.needsUpdate=!1,this._frustum=new lo,this._frameExtents=new et(1,1),this._viewportCount=1,this._viewports=[new Lt(0,0,1,1)]}getViewportCount(){return this._viewportCount}getCamera(){return this.camera}getFrustum(){return this._frustum}updateMatrices(e){let t=this.camera;Fb.setFromMatrixPosition(e.matrixWorld),t.position.copy(Fb),kb.setFromMatrixPosition(e.target.matrixWorld),t.lookAt(kb),t.updateMatrixWorld(),this._updateMatrix(t,this.matrix,this._frustum)}_updateMatrix(e,t,i,r){bv.multiplyMatrices(e.projectionMatrix,e.matrixWorldInverse),i.setFromProjectionMatrix(bv,e.coordinateSystem,e.reversedDepth);let o=this._frameExtents,s=r?r.z/o.x:1,a=r?r.w/o.y:1,c=r?r.x/o.x:0,l=r?r.y/o.y:0;e.coordinateSystem===Aa||e.reversedDepth?t.set(.5*s,0,0,.5*s+c,0,.5*a,0,.5*a+l,0,0,1,0,0,0,0,1):t.set(.5*s,0,0,.5*s+c,0,.5*a,0,.5*a+l,0,0,.5,.5,0,0,0,1),t.multiply(bv)}getViewport(e){return this._viewports[e]}getFrameExtents(){return this._frameExtents}dispose(){this.map&&this.map.dispose(),this.mapPass&&this.mapPass.dispose()}copy(e){return this.camera=e.camera.clone(),this.intensity=e.intensity,this.bias=e.bias,this.radius=e.radius,this.autoUpdate=e.autoUpdate,this.needsUpdate=e.needsUpdate,this.normalBias=e.normalBias,this.blurSamples=e.blurSamples,this.mapSize.copy(e.mapSize),this.mapType=e.mapType,this.biasNode=e.biasNode,this}clone(){return new this.constructor().copy(this)}toJSON(){let e={};return e.intensity=this.intensity,e.bias=this.bias,e.normalBias=this.normalBias,e.radius=this.radius,e.blurSamples=this.blurSamples,e.mapSize=this.mapSize.toArray(),e.mapType=this.mapType,e.camera=this.camera.toJSON(!1).object,delete e.camera.matrix,e}},qf=new F,Yf=new $n,tr=new F,Pl=class extends zt{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new wt,this.projectionMatrix=new wt,this.projectionMatrixInverse=new wt,this.coordinateSystem=yi,this._reversedDepth=!1}get reversedDepth(){return this._reversedDepth}copy(e,t){return super.copy(e,t),this.matrixWorldInverse.copy(e.matrixWorldInverse),this.projectionMatrix.copy(e.projectionMatrix),this.projectionMatrixInverse.copy(e.projectionMatrixInverse),this.coordinateSystem=e.coordinateSystem,this}getWorldDirection(e){return super.getWorldDirection(e).negate()}updateMatrixWorld(e){super.updateMatrixWorld(e),this.matrixWorld.decompose(qf,Yf,tr),tr.x===1&&tr.y===1&&tr.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(qf,Yf,tr.set(1,1,1)).invert()}updateWorldMatrix(e,t,i=!1){super.updateWorldMatrix(e,t,i),this.matrixWorld.decompose(qf,Yf,tr),tr.x===1&&tr.y===1&&tr.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(qf,Yf,tr.set(1,1,1)).invert()}clone(){return new this.constructor().copy(this)}},so=new F,Ub=new et,Bb=new et,In=class extends Pl{constructor(e=50,t=1,i=.1,r=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=e,this.zoom=1,this.near=i,this.far=r,this.focus=10,this.aspect=t,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.fov=e.fov,this.zoom=e.zoom,this.near=e.near,this.far=e.far,this.focus=e.focus,this.aspect=e.aspect,this.view=e.view===null?null:Object.assign({},e.view),this.filmGauge=e.filmGauge,this.filmOffset=e.filmOffset,this}setFocalLength(e){let t=.5*this.getFilmHeight()/e;this.fov=Na*2*Math.atan(t),this.updateProjectionMatrix()}getFocalLength(){let e=Math.tan(ul*.5*this.fov);return .5*this.getFilmHeight()/e}getEffectiveFOV(){return Na*2*Math.atan(Math.tan(ul*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}getViewBounds(e,t,i){so.set(-1,-1,.5).applyMatrix4(this.projectionMatrixInverse),t.set(so.x,so.y).multiplyScalar(-e/so.z),so.set(1,1,.5).applyMatrix4(this.projectionMatrixInverse),i.set(so.x,so.y).multiplyScalar(-e/so.z)}getViewSize(e,t){return this.getViewBounds(e,Ub,Bb),t.subVectors(Bb,Ub)}setViewOffset(e,t,i,r,o,s){this.aspect=e/t,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=o,this.view.height=s,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=this.near,t=e*Math.tan(ul*.5*this.fov)/this.zoom,i=2*t,r=this.aspect*i,o=-.5*r,s=this.view;if(this.view!==null&&this.view.enabled){let c=s.fullWidth,l=s.fullHeight;o+=s.offsetX*r/c,t-=s.offsetY*i/l,r*=s.width/c,i*=s.height/l}let a=this.filmOffset;a!==0&&(o+=e*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(o,o+r,t,t-i,e,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.fov=this.fov,t.object.zoom=this.zoom,t.object.near=this.near,t.object.far=this.far,t.object.focus=this.focus,t.object.aspect=this.aspect,this.view!==null&&(t.object.view=Object.assign({},this.view)),t.object.filmGauge=this.filmGauge,t.object.filmOffset=this.filmOffset,t}};var Rv=class extends Nl{constructor(){super(new In(90,1,.5,500)),this.isPointLightShadow=!0}},mo=class extends Ua{constructor(e,t,i=0,r=2){super(e,t),this.isPointLight=!0,this.type="PointLight",this.distance=i,this.decay=r,this.shadow=new Rv}get power(){return this.intensity*4*Math.PI}set power(e){this.intensity=e/(4*Math.PI)}dispose(){super.dispose(),this.shadow.dispose()}copy(e,t){return super.copy(e,t),this.distance=e.distance,this.decay=e.decay,this.shadow=e.shadow.clone(),this}toJSON(e){let t=super.toJSON(e);return t.object.distance=this.distance,t.object.decay=this.decay,t.object.shadow=this.shadow.toJSON(),t}},Ol=class extends Pl{constructor(e=-1,t=1,i=1,r=-1,o=.1,s=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=e,this.right=t,this.top=i,this.bottom=r,this.near=o,this.far=s,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.left=e.left,this.right=e.right,this.top=e.top,this.bottom=e.bottom,this.near=e.near,this.far=e.far,this.zoom=e.zoom,this.view=e.view===null?null:Object.assign({},e.view),this}setViewOffset(e,t,i,r,o,s){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=o,this.view.height=s,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=(this.right-this.left)/(2*this.zoom),t=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,r=(this.top+this.bottom)/2,o=i-e,s=i+e,a=r+t,c=r-t;if(this.view!==null&&this.view.enabled){let l=(this.right-this.left)/this.view.fullWidth/this.zoom,u=(this.top-this.bottom)/this.view.fullHeight/this.zoom;o+=l*this.view.offsetX,s=o+l*this.view.width,a-=u*this.view.offsetY,c=a-u*this.view.height}this.projectionMatrix.makeOrthographic(o,s,a,c,this.near,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.zoom=this.zoom,t.object.left=this.left,t.object.right=this.right,t.object.top=this.top,t.object.bottom=this.bottom,t.object.near=this.near,t.object.far=this.far,this.view!==null&&(t.object.view=Object.assign({},this.view)),t}},Dv=class extends Nl{constructor(){super(new Ol(-5,5,5,-5,.5,500)),this.isDirectionalLightShadow=!0}},Ba=class extends Ua{constructor(e,t){super(e,t),this.isDirectionalLight=!0,this.type="DirectionalLight",this.position.copy(zt.DEFAULT_UP),this.updateMatrix(),this.target=new zt,this.shadow=new Dv}dispose(){super.dispose(),this.shadow.dispose()}copy(e){return super.copy(e),this.target=e.target.clone(),this.shadow=e.shadow.clone(),this}toJSON(e){let t=super.toJSON(e);return t.object.shadow=this.shadow.toJSON(),t.object.target=this.target.uuid,t}};var ba=-90,wa=1,Ha=class extends zt{constructor(e,t,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let r=new In(ba,wa,e,t);r.layers=this.layers,this.add(r);let o=new In(ba,wa,e,t);o.layers=this.layers,this.add(o);let s=new In(ba,wa,e,t);s.layers=this.layers,this.add(s);let a=new In(ba,wa,e,t);a.layers=this.layers,this.add(a);let c=new In(ba,wa,e,t);c.layers=this.layers,this.add(c);let l=new In(ba,wa,e,t);l.layers=this.layers,this.add(l)}updateCoordinateSystem(){let e=this.coordinateSystem,t=this.children.concat(),[i,r,o,s,a,c]=t;for(let l of t)this.remove(l);if(e===yi)i.up.set(0,1,0),i.lookAt(1,0,0),r.up.set(0,1,0),r.lookAt(-1,0,0),o.up.set(0,0,-1),o.lookAt(0,1,0),s.up.set(0,0,1),s.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),c.up.set(0,1,0),c.lookAt(0,0,-1);else if(e===Aa)i.up.set(0,-1,0),i.lookAt(-1,0,0),r.up.set(0,-1,0),r.lookAt(1,0,0),o.up.set(0,0,1),o.lookAt(0,1,0),s.up.set(0,0,-1),s.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),c.up.set(0,-1,0),c.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+e);for(let l of t)this.add(l),l.updateMatrixWorld()}update(e,t){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:r}=this;this.coordinateSystem!==e.coordinateSystem&&(this.coordinateSystem=e.coordinateSystem,this.updateCoordinateSystem());let[o,s,a,c,l,u]=this.children,d=e.getRenderTarget(),f=e.getActiveCubeFace(),h=e.getActiveMipmapLevel(),g=e.xr.enabled;e.xr.enabled=!1;let _=i.texture.mipmapsAutoUpdate;i.texture.mipmapsAutoUpdate=!1;let p=!1;e.isWebGLRenderer===!0?p=e.state.buffers.depth.getReversed():p=e.reversedDepthBuffer,e.setRenderTarget(i,0,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,o),e.setRenderTarget(i,1,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,s),e.setRenderTarget(i,2,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,a),e.setRenderTarget(i,3,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,c),e.setRenderTarget(i,4,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,l),i.texture.mipmapsAutoUpdate=_,e.setRenderTarget(i,5,r),p&&e.autoClear===!1&&e.clearDepth(),e.render(t,u),e.setRenderTarget(d,f,h),e.xr.enabled=g,i.texture.needsPMREMUpdate=!0}},bh=class extends In{constructor(e=[]){super(),this.isArrayCamera=!0,this.isMultiViewCamera=!1,this.cameras=e,this.perCameraFrustumCulled=!1}};var l0="\\[\\]\\.:\\/",EO=new RegExp("["+l0+"]","g"),u0="[^"+l0+"]",MO="[^"+l0.replace("\\.","")+"]",bO=/((?:WC+[\/:])*)/.source.replace("WC",u0),wO=/(WCOD+)?/.source.replace("WCOD",MO),TO=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",u0),CO=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",u0),IO=new RegExp("^"+bO+wO+TO+CO+"$"),AO=["material","materials","bones","map"],Nv=class{constructor(e,t,i){let r=i||Nt.parseTrackName(t);this._targetGroup=e,this._bindings=e.subscribe_(t,r)}getValue(e,t){this.bind();let i=this._targetGroup.nCachedObjects_,r=this._bindings[i];r!==void 0&&r.getValue(e,t)}setValue(e,t){let i=this._bindings;for(let r=this._targetGroup.nCachedObjects_,o=i.length;r!==o;++r)i[r].setValue(e,t)}bind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].bind()}unbind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].unbind()}},Nt=class n{constructor(e,t,i){this.path=t,this.parsedPath=i||n.parseTrackName(t),this.node=n.findNode(e,this.parsedPath.nodeName),this.rootNode=e,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(e,t,i){return e&&e.isAnimationObjectGroup?new n.Composite(e,t,i):new n(e,t,i)}static sanitizeNodeName(e){return e.replace(/\s/g,"_").replace(EO,"")}static parseTrackName(e){let t=IO.exec(e);if(t===null)throw new Error("THREE.PropertyBinding: Cannot parse trackName: "+e);let i={nodeName:t[2],objectName:t[3],objectIndex:t[4],propertyName:t[5],propertyIndex:t[6]},r=i.nodeName&&i.nodeName.lastIndexOf(".");if(r!==void 0&&r!==-1){let o=i.nodeName.substring(r+1);AO.indexOf(o)!==-1&&(i.nodeName=i.nodeName.substring(0,r),i.objectName=o)}if(i.propertyName===null||i.propertyName.length===0)throw new Error("THREE.PropertyBinding: can not parse propertyName from trackName: "+e);return i}static findNode(e,t){if(t===void 0||t===""||t==="."||t===-1||t===e.name||t===e.uuid)return e;if(e.skeleton){let i=e.skeleton.getBoneByName(t);if(i!==void 0)return i}if(e.children){let i=function(o){for(let s=0;s<o.length;s++){let a=o[s];if(a.name===t||a.uuid===t)return a;let c=i(a.children);if(c)return c}return null},r=i(e.children);if(r)return r}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(e,t){e[t]=this.targetObject[this.propertyName]}_getValue_array(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)e[t++]=i[r]}_getValue_arrayElement(e,t){e[t]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(e,t){this.resolvedProperty.toArray(e,t)}_setValue_direct(e,t){this.targetObject[this.propertyName]=e[t]}_setValue_direct_setNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)i[r]=e[t++]}_setValue_array_setNeedsUpdate(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)i[r]=e[t++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)i[r]=e[t++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(e,t){this.resolvedProperty[this.propertyIndex]=e[t]}_setValue_arrayElement_setNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(e,t){this.resolvedProperty.fromArray(e,t)}_setValue_fromArray_setNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(e,t){this.bind(),this.getValue(e,t)}_setValue_unbound(e,t){this.bind(),this.setValue(e,t)}bind(){let e=this.node,t=this.parsedPath,i=t.objectName,r=t.propertyName,o=t.propertyIndex;if(e||(e=n.findNode(this.rootNode,t.nodeName),this.node=e),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!e){ke("PropertyBinding: No target node found for track: "+this.path+".");return}if(i){let l=t.objectIndex;switch(i){case"materials":if(!e.material){He("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.materials){He("PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}e=e.material.materials;break;case"bones":if(!e.skeleton){He("PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}e=e.skeleton.bones;for(let u=0;u<e.length;u++)if(e[u].name===l){l=u;break}break;case"map":if("map"in e){e=e.map;break}if(!e.material){He("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.map){He("PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}e=e.material.map;break;default:if(e[i]===void 0){He("PropertyBinding: Can not bind to objectName of node undefined.",this);return}e=e[i]}if(l!==void 0){if(e[l]===void 0){He("PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,e);return}e=e[l]}}let s=e[r];if(s===void 0){let l=t.nodeName;He("PropertyBinding: Trying to update property for track: "+l+"."+r+" but it wasn't found.",e);return}let a=this.Versioning.None;this.targetObject=e,e.isMaterial===!0?a=this.Versioning.NeedsUpdate:e.isObject3D===!0&&(a=this.Versioning.MatrixWorldNeedsUpdate);let c=this.BindingType.Direct;if(o!==void 0){if(r==="morphTargetInfluences"){if(!e.geometry){He("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!e.geometry.morphAttributes){He("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}e.morphTargetDictionary[o]!==void 0&&(o=e.morphTargetDictionary[o])}c=this.BindingType.ArrayElement,this.resolvedProperty=s,this.propertyIndex=o}else s.fromArray!==void 0&&s.toArray!==void 0?(c=this.BindingType.HasFromToArray,this.resolvedProperty=s):Array.isArray(s)?(c=this.BindingType.EntireArray,this.resolvedProperty=s):this.propertyName=r;this.getValue=this.GetterByBindingType[c],this.setValue=this.SetterByBindingTypeAndVersioning[c][a]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}};Nt.Composite=Nv;Nt.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};Nt.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};Nt.prototype.GetterByBindingType=[Nt.prototype._getValue_direct,Nt.prototype._getValue_array,Nt.prototype._getValue_arrayElement,Nt.prototype._getValue_toArray];Nt.prototype.SetterByBindingTypeAndVersioning=[[Nt.prototype._setValue_direct,Nt.prototype._setValue_direct_setNeedsUpdate,Nt.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[Nt.prototype._setValue_array,Nt.prototype._setValue_array_setNeedsUpdate,Nt.prototype._setValue_array_setMatrixWorldNeedsUpdate],[Nt.prototype._setValue_arrayElement,Nt.prototype._setValue_arrayElement_setNeedsUpdate,Nt.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[Nt.prototype._setValue_fromArray,Nt.prototype._setValue_fromArray_setNeedsUpdate,Nt.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var mX=new Float32Array(1);var Pv=class{static{this.prototype.isMatrix2=!0}constructor(e,t,i,r){this.elements=[1,0,0,1],e!==void 0&&this.set(e,t,i,r)}identity(){return this.set(1,0,0,1),this}fromArray(e,t=0){for(let i=0;i<4;i++)this.elements[i]=e[i+t];return this}set(e,t,i,r){let o=this.elements;return o[0]=e,o[2]=t,o[1]=i,o[3]=r,this}};function d0(n,e,t,i){let r=RO(i);switch(t){case Kv:return n*e;case Nh:return n*e/r.components*r.byteLength;case Ph:return n*e/r.components*r.byteLength;case yo:return n*e*2/r.components*r.byteLength;case Oh:return n*e*2/r.components*r.byteLength;case Jv:return n*e*3/r.components*r.byteLength;case Gi:return n*e*4/r.components*r.byteLength;case Lh:return n*e*4/r.components*r.byteLength;case kl:case Ul:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case Bl:case Hl:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case kh:case Bh:return Math.max(n,16)*Math.max(e,8)/4;case Fh:case Uh:return Math.max(n,8)*Math.max(e,8)/2;case Hh:case Vh:case Gh:case jh:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case zh:case Vl:case Wh:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case $h:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case qh:return Math.floor((n+4)/5)*Math.floor((e+3)/4)*16;case Yh:return Math.floor((n+4)/5)*Math.floor((e+4)/5)*16;case Xh:return Math.floor((n+5)/6)*Math.floor((e+4)/5)*16;case Zh:return Math.floor((n+5)/6)*Math.floor((e+5)/6)*16;case Kh:return Math.floor((n+7)/8)*Math.floor((e+4)/5)*16;case Jh:return Math.floor((n+7)/8)*Math.floor((e+5)/6)*16;case Qh:return Math.floor((n+7)/8)*Math.floor((e+7)/8)*16;case ep:return Math.floor((n+9)/10)*Math.floor((e+4)/5)*16;case tp:return Math.floor((n+9)/10)*Math.floor((e+5)/6)*16;case np:return Math.floor((n+9)/10)*Math.floor((e+7)/8)*16;case ip:return Math.floor((n+9)/10)*Math.floor((e+9)/10)*16;case rp:return Math.floor((n+11)/12)*Math.floor((e+9)/10)*16;case op:return Math.floor((n+11)/12)*Math.floor((e+11)/12)*16;case sp:case ap:case cp:return Math.ceil(n/4)*Math.ceil(e/4)*16;case lp:case up:return Math.ceil(n/4)*Math.ceil(e/4)*8;case zl:case dp:return Math.ceil(n/4)*Math.ceil(e/4)*16}throw new Error(`Unable to determine texture byte length for ${t} format.`)}function RO(n){switch(n){case Xn:case qv:return{byteLength:1,components:1};case ja:case Yv:case zi:return{byteLength:2,components:1};case Rh:case Dh:return{byteLength:2,components:4};case Vi:case Ah:case xi:return{byteLength:4,components:1};case Xv:case Zv:return{byteLength:4,components:3}}throw new Error(`THREE.TextureUtils: Unknown texture type ${n}.`)}typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:"187"}}));typeof window<"u"&&(window.__THREE__?ke("WARNING: Multiple instances of Three.js being imported."):window.__THREE__="187");function Zw(){let n=null,e=!1,t=null,i=null;function r(o,s){i=n.requestAnimationFrame(r),t(o,s)}return{start:function(){e!==!0&&t!==null&&n!==null&&(i=n.requestAnimationFrame(r),e=!0)},stop:function(){n!==null&&n.cancelAnimationFrame(i),e=!1},setAnimationLoop:function(o){t=o},setContext:function(o){n=o}}}function PO(n){let e=new WeakMap;function t(a,c){let l=a.array,u=a.usage,d=l.byteLength,f=n.createBuffer();n.bindBuffer(c,f),n.bufferData(c,l,u),a.onUploadCallback();let h;if(l instanceof Float32Array)h=n.FLOAT;else if(typeof Float16Array<"u"&&l instanceof Float16Array)h=n.HALF_FLOAT;else if(l instanceof Uint16Array)a.isFloat16BufferAttribute?h=n.HALF_FLOAT:h=n.UNSIGNED_SHORT;else if(l instanceof Int16Array)h=n.SHORT;else if(l instanceof Uint32Array)h=n.UNSIGNED_INT;else if(l instanceof Int32Array)h=n.INT;else if(l instanceof Int8Array)h=n.BYTE;else if(l instanceof Uint8Array)h=n.UNSIGNED_BYTE;else if(l instanceof Uint8ClampedArray)h=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+l);return{buffer:f,type:h,bytesPerElement:l.BYTES_PER_ELEMENT,version:a.version,size:d}}function i(a,c,l){let u=c.array,d=c.updateRanges;if(n.bindBuffer(l,a),d.length===0)n.bufferSubData(l,0,u);else{d.sort((h,g)=>h.start-g.start);let f=0;for(let h=1;h<d.length;h++){let g=d[f],_=d[h];_.start<=g.start+g.count+1?g.count=Math.max(g.count,_.start+_.count-g.start):(++f,d[f]=_)}d.length=f+1;for(let h=0,g=d.length;h<g;h++){let _=d[h];n.bufferSubData(l,_.start*u.BYTES_PER_ELEMENT,u,_.start,_.count)}c.clearUpdateRanges()}c.onUploadCallback()}function r(a){return a.isInterleavedBufferAttribute&&(a=a.data),e.get(a)}function o(a){a.isInterleavedBufferAttribute&&(a=a.data);let c=e.get(a);c&&(n.deleteBuffer(c.buffer),e.delete(a))}function s(a,c){if(a.isInterleavedBufferAttribute&&(a=a.data),a.isGLBufferAttribute){let u=e.get(a);(!u||u.version<a.version)&&e.set(a,{buffer:a.buffer,type:a.type,bytesPerElement:a.elementSize,version:a.version});return}let l=e.get(a);if(l===void 0)e.set(a,t(a,c));else if(l.version<a.version){if(l.size!==a.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");i(l.buffer,a,c),l.version=a.version}}return{get:r,remove:o,update:s}}var OO=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,LO=`#ifdef USE_ALPHAHASH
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
#endif`,FO=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,kO=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,UO=`#ifdef USE_ALPHATEST
	#ifdef ALPHA_TO_COVERAGE
	diffuseColor.a = smoothstep( alphaTest, alphaTest + fwidth( diffuseColor.a ), diffuseColor.a );
	if ( diffuseColor.a == 0.0 ) discard;
	#else
	if ( diffuseColor.a < alphaTest ) discard;
	#endif
#endif`,BO=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,HO=`#ifdef USE_AOMAP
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
#endif`,VO=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,zO=`#ifdef USE_BATCHING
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
#endif`,GO=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( getIndirectIndex( gl_DrawID ) );
#endif`,jO=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,WO=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,$O=`float G_BlinnPhong_Implicit( ) {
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
} // validated`,qO=`#ifdef USE_IRIDESCENCE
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
#endif`,YO=`#ifdef USE_BUMPMAP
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
#endif`,XO=`#if NUM_CLIPPING_PLANES > 0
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
#endif`,ZO=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,KO=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,JO=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,QO=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#endif`,eL=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#endif`,tL=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	varying vec4 vColor;
#endif`,nL=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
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
#endif`,iL=`#define PI 3.141592653589793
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
} // validated`,rL=`vec3 transformedNormal = objectNormal;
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
#endif`,oL=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,sL=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,aL=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	#ifdef DECODE_VIDEO_TEXTURE_EMISSIVE
		emissiveColor = sRGBTransferEOTF( emissiveColor );
	#endif
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,cL=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,lL="gl_FragColor = linearToOutputTexel( gl_FragColor );",uL=`vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferEOTF( in vec4 value ) {
	return vec4( mix( pow( value.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), value.rgb * 0.0773993808, vec3( lessThanEqual( value.rgb, vec3( 0.04045 ) ) ) ), value.a );
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}`,dL=`#ifdef USE_ENVMAP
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
#endif`,fL=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform mat3 envMapRotation;
	uniform samplerCube envMap;
	#ifdef ENVMAP_TYPE_PMREM
		float roughnessToMip( const in float roughness ) {
			float r = clamp( roughness, 0.0, 1.0 );
			return ENVMAP_MAX_LOD * r * ( 2.0 - r );
		}
	#endif
#endif`,hL=`#ifdef USE_ENVMAP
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
#endif`,pL=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,mL=`#ifdef USE_ENVMAP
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
#endif`,gL=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,yL=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,vL=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,_L=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,xL=`#ifdef USE_GRADIENTMAP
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
}`,SL=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,EL=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,ML=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,bL=`uniform bool receiveShadow;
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
#include <lightprobes_pars_fragment>`,wL=`#ifdef USE_ENVMAP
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
#endif`,TL=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,CL=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,IL=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,AL=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,RL=`PhysicalMaterial material;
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
#endif`,DL=`uniform sampler2D dfgLUT;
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
}`,NL=`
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
#endif`,PL=`#if defined( RE_IndirectDiffuse )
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
#endif`,OL=`#if defined( RE_IndirectDiffuse )
	#if defined( LAMBERT ) || defined( PHONG )
		irradiance += iblIrradiance;
	#endif
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,LL=`#if NUM_LIGHT_PROBE_GRIDS > 0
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
#endif`,FL=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	gl_FragDepth = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,kL=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,UL=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,BL=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	vFragDepth = 1.0 + gl_Position.w;
	vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
#endif`,HL=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = sRGBTransferEOTF( sampledDiffuseColor );
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,VL=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,zL=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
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
#endif`,GL=`#if defined( USE_POINTS_UV )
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
#endif`,jL=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,WL=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,$L=`#ifdef USE_INSTANCING_MORPH
	float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	float morphTargetBaseInfluence = texelFetch( morphTexture, ivec2( 0, gl_InstanceID ), 0 ).r;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		morphTargetInfluences[i] =  texelFetch( morphTexture, ivec2( i + 1, gl_InstanceID ), 0 ).r;
	}
#endif`,qL=`#if defined( USE_MORPHCOLORS )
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
#endif`,YL=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,XL=`#ifdef USE_MORPHTARGETS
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
#endif`,ZL=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,KL=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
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
vec3 nonPerturbedNormal = normal;`,JL=`#ifdef USE_NORMALMAP_OBJECTSPACE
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
#endif`,QL=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,eF=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,tF=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
		#ifdef FLIP_SIDED
			vBitangent = - vBitangent;
		#endif
	#endif
#endif`,nF=`#ifdef USE_NORMALMAP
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
#endif`,iF=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,rF=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,oF=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,sF=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,aF=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,cF=`vec3 packNormalToRGB( const in vec3 normal ) {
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
}`,lF=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,uF=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,dF=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,fF=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,hF=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,pF=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,mF=`#if NUM_SPOT_LIGHT_COORDS > 0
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
#endif`,gF=`#if NUM_SPOT_LIGHT_COORDS > 0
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
#endif`,yF=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_SUN_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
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
#endif`,vF=`float getShadowMask() {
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
}`,_F=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,xF=`#ifdef USE_SKINNING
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
#endif`,SF=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,EF=`#ifdef USE_SKINNING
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
#endif`,MF=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,bF=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,wF=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,TF=`#ifndef saturate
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
vec3 CustomToneMapping( vec3 color ) { return color; }`,CF=`#ifdef USE_TRANSMISSION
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
#endif`,IF=`#ifdef USE_TRANSMISSION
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
#endif`,AF=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,RF=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,DF=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,NF=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,PF=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,OF=`uniform sampler2D t2D;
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
}`,LF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,FF=`uniform float backgroundBlurriness;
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
}`,kF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,UF=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,BF=`#include <common>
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
}`,HF=`#if DEPTH_PACKING == 3200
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
}`,VF=`#define DISTANCE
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
}`,zF=`#define DISTANCE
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
}`,GF=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,jF=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,WF=`uniform float scale;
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
}`,$F=`uniform vec3 diffuse;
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
}`,qF=`#include <common>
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
}`,YF=`uniform vec3 diffuse;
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
}`,XF=`#define LAMBERT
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
}`,ZF=`#define LAMBERT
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
}`,KF=`#define MATCAP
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
}`,JF=`#define MATCAP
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
}`,QF=`#define NORMAL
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
}`,e2=`#define NORMAL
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
}`,t2=`#define PHONG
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
}`,n2=`#define PHONG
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
}`,i2=`#define STANDARD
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
}`,r2=`#define STANDARD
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
}`,o2=`#define TOON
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
}`,s2=`#define TOON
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
}`,a2=`uniform float size;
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
}`,c2=`uniform vec3 diffuse;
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
}`,l2=`#include <common>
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
}`,u2=`uniform vec3 color;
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
}`,d2=`uniform float rotation;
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
}`,f2=`uniform vec3 diffuse;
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
}`,Je={alphahash_fragment:OO,alphahash_pars_fragment:LO,alphamap_fragment:FO,alphamap_pars_fragment:kO,alphatest_fragment:UO,alphatest_pars_fragment:BO,aomap_fragment:HO,aomap_pars_fragment:VO,batching_pars_vertex:zO,batching_vertex:GO,begin_vertex:jO,beginnormal_vertex:WO,bsdfs:$O,iridescence_fragment:qO,bumpmap_pars_fragment:YO,clipping_planes_fragment:XO,clipping_planes_pars_fragment:ZO,clipping_planes_pars_vertex:KO,clipping_planes_vertex:JO,color_fragment:QO,color_pars_fragment:eL,color_pars_vertex:tL,color_vertex:nL,common:iL,defaultnormal_vertex:rL,displacementmap_pars_vertex:oL,displacementmap_vertex:sL,emissivemap_fragment:aL,emissivemap_pars_fragment:cL,colorspace_fragment:lL,colorspace_pars_fragment:uL,envmap_fragment:dL,envmap_common_pars_fragment:fL,envmap_pars_fragment:hL,envmap_pars_vertex:pL,envmap_physical_pars_fragment:wL,envmap_vertex:mL,fog_vertex:gL,fog_pars_vertex:yL,fog_fragment:vL,fog_pars_fragment:_L,gradientmap_pars_fragment:xL,lightmap_pars_fragment:SL,lights_lambert_fragment:EL,lights_lambert_pars_fragment:ML,lights_pars_begin:bL,lights_toon_fragment:TL,lights_toon_pars_fragment:CL,lights_phong_fragment:IL,lights_phong_pars_fragment:AL,lights_physical_fragment:RL,lights_physical_pars_fragment:DL,lights_fragment_begin:NL,lights_fragment_maps:PL,lights_fragment_end:OL,lightprobes_pars_fragment:LL,logdepthbuf_fragment:FL,logdepthbuf_pars_fragment:kL,logdepthbuf_pars_vertex:UL,logdepthbuf_vertex:BL,map_fragment:HL,map_pars_fragment:VL,map_particle_fragment:zL,map_particle_pars_fragment:GL,metalnessmap_fragment:jL,metalnessmap_pars_fragment:WL,morphinstance_vertex:$L,morphcolor_vertex:qL,morphnormal_vertex:YL,morphtarget_pars_vertex:XL,morphtarget_vertex:ZL,normal_fragment_begin:KL,normal_fragment_maps:JL,normal_pars_fragment:QL,normal_pars_vertex:eF,normal_vertex:tF,normalmap_pars_fragment:nF,clearcoat_normal_fragment_begin:iF,clearcoat_normal_fragment_maps:rF,clearcoat_pars_fragment:oF,iridescence_pars_fragment:sF,opaque_fragment:aF,packing:cF,premultiplied_alpha_fragment:lF,project_vertex:uF,dithering_fragment:dF,dithering_pars_fragment:fF,roughnessmap_fragment:hF,roughnessmap_pars_fragment:pF,shadowmap_pars_fragment:mF,shadowmap_pars_vertex:gF,shadowmap_vertex:yF,shadowmask_pars_fragment:vF,skinbase_vertex:_F,skinning_pars_vertex:xF,skinning_vertex:SF,skinnormal_vertex:EF,specularmap_fragment:MF,specularmap_pars_fragment:bF,tonemapping_fragment:wF,tonemapping_pars_fragment:TF,transmission_fragment:CF,transmission_pars_fragment:IF,uv_pars_fragment:AF,uv_pars_vertex:RF,uv_vertex:DF,worldpos_vertex:NF,background_vert:PF,background_frag:OF,backgroundCube_vert:LF,backgroundCube_frag:FF,cube_vert:kF,cube_frag:UF,depth_vert:BF,depth_frag:HF,distance_vert:VF,distance_frag:zF,equirect_vert:GF,equirect_frag:jF,linedashed_vert:WF,linedashed_frag:$F,meshbasic_vert:qF,meshbasic_frag:YF,meshlambert_vert:XF,meshlambert_frag:ZF,meshmatcap_vert:KF,meshmatcap_frag:JF,meshnormal_vert:QF,meshnormal_frag:e2,meshphong_vert:t2,meshphong_frag:n2,meshphysical_vert:i2,meshphysical_frag:r2,meshtoon_vert:o2,meshtoon_frag:s2,points_vert:a2,points_frag:c2,shadow_vert:l2,shadow_frag:u2,sprite_vert:d2,sprite_frag:f2},Ee={common:{diffuse:{value:new Ye(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new Ve},alphaMap:{value:null},alphaMapTransform:{value:new Ve},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new Ve}},envmap:{envMap:{value:null},envMapRotation:{value:new Ve},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98},dfgLUT:{value:null}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new Ve}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new Ve}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new Ve},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new Ve},normalScale:{value:new et(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new Ve},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new Ve}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new Ve}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new Ve}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new Ye(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},sunLights:{value:[],properties:{direction:{},color:{}}},sunLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},sunShadowMatrix:{value:[]},sunShadowCascade:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null},probesSH:{value:[]},probesMin:{value:[]},probesMax:{value:[]},probesResolution:{value:[]}},points:{diffuse:{value:new Ye(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new Ve},alphaTest:{value:0},uvTransform:{value:new Ve}},sprite:{diffuse:{value:new Ye(16777215)},opacity:{value:1},center:{value:new et(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new Ve},alphaMap:{value:null},alphaMapTransform:{value:new Ve},alphaTest:{value:0}}},cr={basic:{uniforms:An([Ee.common,Ee.specularmap,Ee.envmap,Ee.aomap,Ee.lightmap,Ee.fog]),vertexShader:Je.meshbasic_vert,fragmentShader:Je.meshbasic_frag},lambert:{uniforms:An([Ee.common,Ee.specularmap,Ee.envmap,Ee.aomap,Ee.lightmap,Ee.emissivemap,Ee.bumpmap,Ee.normalmap,Ee.displacementmap,Ee.fog,Ee.lights,{emissive:{value:new Ye(0)},envMapIntensity:{value:1}}]),vertexShader:Je.meshlambert_vert,fragmentShader:Je.meshlambert_frag},phong:{uniforms:An([Ee.common,Ee.specularmap,Ee.envmap,Ee.aomap,Ee.lightmap,Ee.emissivemap,Ee.bumpmap,Ee.normalmap,Ee.displacementmap,Ee.fog,Ee.lights,{emissive:{value:new Ye(0)},specular:{value:new Ye(1118481)},shininess:{value:30},envMapIntensity:{value:1}}]),vertexShader:Je.meshphong_vert,fragmentShader:Je.meshphong_frag},standard:{uniforms:An([Ee.common,Ee.envmap,Ee.aomap,Ee.lightmap,Ee.emissivemap,Ee.bumpmap,Ee.normalmap,Ee.displacementmap,Ee.roughnessmap,Ee.metalnessmap,Ee.fog,Ee.lights,{emissive:{value:new Ye(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:Je.meshphysical_vert,fragmentShader:Je.meshphysical_frag},toon:{uniforms:An([Ee.common,Ee.aomap,Ee.lightmap,Ee.emissivemap,Ee.bumpmap,Ee.normalmap,Ee.displacementmap,Ee.gradientmap,Ee.fog,Ee.lights,{emissive:{value:new Ye(0)}}]),vertexShader:Je.meshtoon_vert,fragmentShader:Je.meshtoon_frag},matcap:{uniforms:An([Ee.common,Ee.bumpmap,Ee.normalmap,Ee.displacementmap,Ee.fog,{matcap:{value:null}}]),vertexShader:Je.meshmatcap_vert,fragmentShader:Je.meshmatcap_frag},points:{uniforms:An([Ee.points,Ee.fog]),vertexShader:Je.points_vert,fragmentShader:Je.points_frag},dashed:{uniforms:An([Ee.common,Ee.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:Je.linedashed_vert,fragmentShader:Je.linedashed_frag},depth:{uniforms:An([Ee.common,Ee.displacementmap]),vertexShader:Je.depth_vert,fragmentShader:Je.depth_frag},normal:{uniforms:An([Ee.common,Ee.bumpmap,Ee.normalmap,Ee.displacementmap,{opacity:{value:1}}]),vertexShader:Je.meshnormal_vert,fragmentShader:Je.meshnormal_frag},sprite:{uniforms:An([Ee.sprite,Ee.fog]),vertexShader:Je.sprite_vert,fragmentShader:Je.sprite_frag},background:{uniforms:{uvTransform:{value:new Ve},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:Je.background_vert,fragmentShader:Je.background_frag},backgroundCube:{uniforms:{envMap:{value:null},backgroundBlurriness:{value:0},backgroundIntensity:{value:1},backgroundRotation:{value:new Ve}},vertexShader:Je.backgroundCube_vert,fragmentShader:Je.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:Je.cube_vert,fragmentShader:Je.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:Je.equirect_vert,fragmentShader:Je.equirect_frag},distance:{uniforms:An([Ee.common,Ee.displacementmap,{referencePosition:{value:new F},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:Je.distance_vert,fragmentShader:Je.distance_frag},shadow:{uniforms:An([Ee.lights,Ee.fog,{color:{value:new Ye(0)},opacity:{value:1}}]),vertexShader:Je.shadow_vert,fragmentShader:Je.shadow_frag}};cr.physical={uniforms:An([cr.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new Ve},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new Ve},clearcoatNormalScale:{value:new et(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new Ve},diffuseRoughness:{value:0},diffuseRoughnessMap:{value:null},diffuseRoughnessMapTransform:{value:new Ve},dispersion:{value:0},retroreflectivity:{value:0},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new Ve},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new Ve},sheen:{value:0},sheenColor:{value:new Ye(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new Ve},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new Ve},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new Ve},transmissionSamplerSize:{value:new et},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new Ve},attenuationDistance:{value:0},attenuationColor:{value:new Ye(0)},specularColor:{value:new Ye(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new Ve},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new Ve},anisotropyVector:{value:new et},anisotropyMap:{value:null},anisotropyMapTransform:{value:new Ve}}]),vertexShader:Je.meshphysical_vert,fragmentShader:Je.meshphysical_frag};var fp={r:0,b:0,g:0},h2=new wt,Kw=new Ve;Kw.set(-1,0,0,0,1,0,0,0,1);function p2(n,e,t,i,r,o){let s=new Ye(0),a=r===!0?0:1,c,l,u=null,d=0,f=null;function h(S){let I=S.isScene===!0?S.background:null;if(I&&I.isTexture){let w=S.backgroundBlurriness>0;I=e.get(I,w)}return I}function g(S){let I=!1,w=h(S);w===null?p(s,a):w&&w.isColor&&(p(w,1),I=!0);let A=n.xr.getEnvironmentBlendMode();A==="additive"?t.buffers.color.setClear(0,0,0,1,o):A==="alpha-blend"&&t.buffers.color.setClear(0,0,0,0,o),(n.autoClear||I)&&(t.buffers.depth.setTest(!0),t.buffers.depth.setMask(!0),t.buffers.color.setMask(!0),n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil))}function _(S,I){let w=h(I);w&&w.isCubeTexture?(l===void 0&&(l=new lt(new qn(1,1,1),new or({name:"BackgroundCubeMaterial",uniforms:ps(cr.backgroundCube.uniforms),vertexShader:cr.backgroundCube.vertexShader,fragmentShader:cr.backgroundCube.fragmentShader,side:xn,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),l.geometry.deleteAttribute("normal"),l.geometry.deleteAttribute("uv"),l.onBeforeRender=function(A,C,y){this.matrixWorld.copyPosition(y.matrixWorld)},Object.defineProperty(l.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),i.update(l)),l.material.uniforms.envMap.value=w,l.material.uniforms.backgroundBlurriness.value=I.backgroundBlurriness,l.material.uniforms.backgroundIntensity.value=I.backgroundIntensity,l.material.uniforms.backgroundRotation.value.setFromMatrix4(h2.makeRotationFromEuler(I.backgroundRotation)).transpose(),w.isRenderTargetTexture===!1&&l.material.uniforms.backgroundRotation.value.premultiply(Kw),l.material.toneMapped=st.getTransfer(w.colorSpace)!==xt,(u!==w||d!==w.version||f!==n.toneMapping)&&(l.material.needsUpdate=!0,u=w,d=w.version,f=n.toneMapping),l.layers.enableAll(),S.unshift(l,l.geometry,l.material,0,0,null)):w&&w.isTexture&&(c===void 0&&(c=new lt(new Yn(2,2),new or({name:"BackgroundMaterial",uniforms:ps(cr.background.uniforms),vertexShader:cr.background.vertexShader,fragmentShader:cr.background.fragmentShader,side:go,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),c.geometry.deleteAttribute("normal"),Object.defineProperty(c.material,"map",{get:function(){return this.uniforms.t2D.value}}),i.update(c)),c.material.uniforms.t2D.value=w,c.material.uniforms.backgroundIntensity.value=I.backgroundIntensity,c.material.toneMapped=st.getTransfer(w.colorSpace)!==xt,w.matrixAutoUpdate===!0&&w.updateMatrix(),c.material.uniforms.uvTransform.value.copy(w.matrix),(u!==w||d!==w.version||f!==n.toneMapping)&&(c.material.needsUpdate=!0,u=w,d=w.version,f=n.toneMapping),c.layers.enableAll(),S.unshift(c,c.geometry,c.material,0,0,null))}function p(S,I){S.getRGB(fp,c0(n)),t.buffers.color.setClear(fp.r,fp.g,fp.b,I,o)}function m(){l!==void 0&&(l.geometry.dispose(),l.material.dispose(),l=void 0),c!==void 0&&(c.geometry.dispose(),c.material.dispose(),c=void 0)}return{getClearColor:function(){return s},setClearColor:function(S,I=1){s.set(S),a=I,p(s,a)},getClearAlpha:function(){return a},setClearAlpha:function(S){a=S,p(s,a)},render:g,addToRenderList:_,dispose:m}}function m2(n,e){let t=n.getParameter(n.MAX_VERTEX_ATTRIBS),i={},r=f(null),o=r,s=!1;function a(L,U,$,N,j){let Z=!1,G=d(L,N,$,U);o!==G&&(o=G,l(o.object)),Z=h(L,N,$,j),Z&&g(L,N,$,j),j!==null&&e.update(j,n.ELEMENT_ARRAY_BUFFER),(Z||s)&&(s=!1,w(L,U,$,N),j!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,e.get(j).buffer))}function c(){return n.createVertexArray()}function l(L){return n.bindVertexArray(L)}function u(L){return n.deleteVertexArray(L)}function d(L,U,$,N){let j=N.wireframe===!0,Z=i[U.id];Z===void 0&&(Z={},i[U.id]=Z);let G=L.isInstancedMesh===!0?L.id:0,se=Z[G];se===void 0&&(se={},Z[G]=se);let q=se[$.id];q===void 0&&(q={},se[$.id]=q);let T=q[j];return T===void 0&&(T=f(c()),q[j]=T),T}function f(L){let U=[],$=[],N=[];for(let j=0;j<t;j++)U[j]=0,$[j]=0,N[j]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:U,enabledAttributes:$,attributeDivisors:N,object:L,attributes:{},index:null}}function h(L,U,$,N){let j=o.attributes,Z=U.attributes,G=0,se=$.getAttributes();for(let q in se)if(se[q].location>=0){let b=j[q],ee=Z[q];if(ee===void 0&&(q==="instanceMatrix"&&L.instanceMatrix&&(ee=L.instanceMatrix),q==="instanceColor"&&L.instanceColor&&(ee=L.instanceColor)),b===void 0||b.attribute!==ee||ee&&b.data!==ee.data)return!0;G++}return o.attributesNum!==G||o.index!==N}function g(L,U,$,N){let j={},Z=U.attributes,G=0,se=$.getAttributes();for(let q in se)if(se[q].location>=0){let b=Z[q];b===void 0&&(q==="instanceMatrix"&&L.instanceMatrix&&(b=L.instanceMatrix),q==="instanceColor"&&L.instanceColor&&(b=L.instanceColor));let ee={};ee.attribute=b,b&&b.data&&(ee.data=b.data),j[q]=ee,G++}o.attributes=j,o.attributesNum=G,o.index=N}function _(){let L=o.newAttributes;for(let U=0,$=L.length;U<$;U++)L[U]=0}function p(L){m(L,0)}function m(L,U){let $=o.newAttributes,N=o.enabledAttributes,j=o.attributeDivisors;$[L]=1,N[L]===0&&(n.enableVertexAttribArray(L),N[L]=1),j[L]!==U&&(n.vertexAttribDivisor(L,U),j[L]=U)}function S(){let L=o.newAttributes,U=o.enabledAttributes;for(let $=0,N=U.length;$<N;$++)U[$]!==L[$]&&(n.disableVertexAttribArray($),U[$]=0)}function I(L,U,$,N,j,Z,G){G===!0?n.vertexAttribIPointer(L,U,$,j,Z):n.vertexAttribPointer(L,U,$,N,j,Z)}function w(L,U,$,N){_();let j=N.attributes,Z=$.getAttributes(),G=U.defaultAttributeValues;for(let se in Z){let q=Z[se];if(q.location>=0){let T=j[se];if(T===void 0&&(se==="instanceMatrix"&&L.instanceMatrix&&(T=L.instanceMatrix),se==="instanceColor"&&L.instanceColor&&(T=L.instanceColor)),T!==void 0){let b=T.normalized,ee=T.itemSize,le=e.get(T);if(le===void 0)continue;let H=le.buffer,te=le.type,ie=le.bytesPerElement,re=te===n.INT||te===n.UNSIGNED_INT||T.gpuType===Ah;if(T.isInterleavedBufferAttribute){let ne=T.data,be=ne.isInterleavedBuffer===!0?ne.stride:ne.itemSize,$e=T.offset;if(ne.isInstancedInterleavedBuffer||ne.isInstancedBufferAttribute){for(let xe=0;xe<q.locationSize;xe++)m(q.location+xe,ne.meshPerAttribute);L.isInstancedMesh!==!0&&N._maxInstanceCount===void 0&&(N._maxInstanceCount=ne.meshPerAttribute*ne.count)}else for(let xe=0;xe<q.locationSize;xe++)p(q.location+xe);n.bindBuffer(n.ARRAY_BUFFER,H);for(let xe=0;xe<q.locationSize;xe++)I(q.location+xe,ee/q.locationSize,te,b,be*ie,($e+ee/q.locationSize*xe)*ie,re)}else{if(T.isInstancedBufferAttribute){for(let ne=0;ne<q.locationSize;ne++)m(q.location+ne,T.meshPerAttribute);L.isInstancedMesh!==!0&&N._maxInstanceCount===void 0&&(N._maxInstanceCount=T.meshPerAttribute*T.count)}else for(let ne=0;ne<q.locationSize;ne++)p(q.location+ne);n.bindBuffer(n.ARRAY_BUFFER,H);for(let ne=0;ne<q.locationSize;ne++)I(q.location+ne,ee/q.locationSize,te,b,ee*ie,ee/q.locationSize*ne*ie,re)}}else if(G!==void 0){let b=G[se];if(b!==void 0)switch(b.length){case 2:n.vertexAttrib2fv(q.location,b);break;case 3:n.vertexAttrib3fv(q.location,b);break;case 4:n.vertexAttrib4fv(q.location,b);break;default:n.vertexAttrib1fv(q.location,b)}}}}S()}function A(){k();for(let L in i){let U=i[L];for(let $ in U){let N=U[$];for(let j in N){let Z=N[j];for(let G in Z)u(Z[G].object),delete Z[G];delete N[j]}}delete i[L]}}function C(L){if(i[L.id]===void 0)return;let U=i[L.id];for(let $ in U){let N=U[$];for(let j in N){let Z=N[j];for(let G in Z)u(Z[G].object),delete Z[G];delete N[j]}}delete i[L.id]}function y(L){for(let U in i){let $=i[U];for(let N in $){let j=$[N];if(j[L.id]===void 0)continue;let Z=j[L.id];for(let G in Z)u(Z[G].object),delete Z[G];delete j[L.id]}}}function E(L){for(let U in i){let $=i[U],N=L.isInstancedMesh===!0?L.id:0,j=$[N];if(j!==void 0){for(let Z in j){let G=j[Z];for(let se in G)u(G[se].object),delete G[se];delete j[Z]}delete $[N],Object.keys($).length===0&&delete i[U]}}}function k(){P(),s=!0,o!==r&&(o=r,l(o.object))}function P(){r.geometry=null,r.program=null,r.wireframe=!1}return{setup:a,reset:k,resetDefaultState:P,dispose:A,releaseStatesOfGeometry:C,releaseStatesOfObject:E,releaseStatesOfProgram:y,initAttributes:_,enableAttribute:p,disableUnusedAttributes:S}}function g2(n,e,t){let i;function r(c){i=c}function o(c,l){n.drawArrays(i,c,l),t.update(l,i,1)}function s(c,l,u){u!==0&&(n.drawArraysInstanced(i,c,l,u),t.update(l,i,u))}function a(c,l,u){if(u===0)return;e.get("WEBGL_multi_draw").multiDrawArraysWEBGL(i,c,0,l,0,u);let f=0;for(let h=0;h<u;h++)f+=l[h];t.update(f,i,1)}this.setMode=r,this.render=o,this.renderInstances=s,this.renderMultiDraw=a}function y2(n,e,t,i){let r;function o(){if(r!==void 0)return r;if(e.has("EXT_texture_filter_anisotropic")===!0){let y=e.get("EXT_texture_filter_anisotropic");r=n.getParameter(y.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else r=0;return r}function s(y){return!(y!==Gi&&i.convert(y)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_FORMAT))}function a(y){let E=y===zi&&(e.has("EXT_color_buffer_half_float")||e.has("EXT_color_buffer_float"));return!(y!==Xn&&y!==xi&&!E&&i.convert(y)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_TYPE))}function c(y){if(y==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";y="mediump"}return y==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let l=t.precision!==void 0?t.precision:"highp",u=c(l);u!==l&&(ke("WebGLRenderer:",l,"not supported, using",u,"instead."),l=u);let d=t.reversedDepthBuffer===!0&&e.has("EXT_clip_control"),f=t.logarithmicDepthBuffer===!0&&d===!1;t.reversedDepthBuffer===!0&&d===!1&&ke("WebGLRenderer: Unable to use reversed depth buffer due to missing EXT_clip_control extension. Fallback to default depth buffer."),t.logarithmicDepthBuffer===!0&&d===!0&&ke("WebGLRenderer: Logarithmic depth buffer is ignored when reversed depth buffer is enabled.");let h=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),g=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),_=n.getParameter(n.MAX_TEXTURE_SIZE),p=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),m=n.getParameter(n.MAX_VERTEX_ATTRIBS),S=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),I=n.getParameter(n.MAX_VARYING_VECTORS),w=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),A=n.getParameter(n.MAX_SAMPLES),C=n.getParameter(n.SAMPLES);return{isWebGL2:!0,getMaxAnisotropy:o,getMaxPrecision:c,textureFormatReadable:s,textureTypeReadable:a,precision:l,logarithmicDepthBuffer:f,reversedDepthBuffer:d,maxTextures:h,maxVertexTextures:g,maxTextureSize:_,maxCubemapSize:p,maxAttributes:m,maxVertexUniforms:S,maxVaryings:I,maxFragmentUniforms:w,maxSamples:A,samples:C}}function v2(n){let e=this,t=null,i=0,r=!1,o=!1,s=new Ui,a=new Ve,c={value:null,needsUpdate:!1};this.uniform=c,this.numPlanes=0,this.numIntersection=0,this.init=function(d,f){let h=d.length!==0||f||i!==0||r;return r=f,i=d.length,h},this.beginShadows=function(){o=!0,u(null)},this.endShadows=function(){o=!1},this.setGlobalState=function(d,f){t=u(d,f,0)},this.setState=function(d,f,h){let g=d.clippingPlanes,_=d.clipIntersection,p=d.clipShadows,m=n.get(d);if(!r||g===null||g.length===0||o&&!p)o?u(null):l();else{let S=o?0:i,I=S*4,w=m.clippingState||null;c.value=w,w=u(g,f,I,h);for(let A=0;A!==I;++A)w[A]=t[A];m.clippingState=w,this.numIntersection=_?this.numPlanes:0,this.numPlanes+=S}};function l(){c.value!==t&&(c.value=t,c.needsUpdate=i>0),e.numPlanes=i,e.numIntersection=0}function u(d,f,h,g){let _=d!==null?d.length:0,p=null;if(_!==0){if(p=c.value,g!==!0||p===null){let m=h+_*4,S=f.matrixWorldInverse;a.getNormalMatrix(S),(p===null||p.length<m)&&(p=new Float32Array(m));for(let I=0,w=h;I!==_;++I,w+=4)s.copy(d[I]).applyMatrix4(S,a),s.normal.toArray(p,w),p[w+3]=s.constant}c.value=p,c.needsUpdate=!0}return e.numPlanes=_,e.numIntersection=0,p}}var $l=class extends ni{constructor(e=1,t={}){super(e,e,t),this.isWebGLCubeRenderTarget=!0;let i={width:e,height:e,depth:1},r=[i,i,i,i,i,i];this.texture=new Ml(r),this._setTextureOptions(t),this.texture.isRenderTargetTexture=!0}fromEquirectangularTexture(e,t){this.texture.type=t.type,this.texture.colorSpace=t.colorSpace,this.texture.generateMipmaps=t.generateMipmaps,this.texture.minFilter=t.minFilter,this.texture.magFilter=t.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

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
			`},r=new qn(5,5,5),o=new or({name:"CubemapFromEquirect",uniforms:ps(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:xn,blending:us});o.uniforms.tEquirect.value=t;let s=new lt(r,o),a=t.minFilter;return t.minFilter===Or&&(t.minFilter=Fn),new Ha(1,10,this).update(e,s),t.minFilter=a,s.geometry.dispose(),s.material.dispose(),this}clear(e,t=!0,i=!0,r=!0){let o=e.getRenderTarget();for(let s=0;s<6;s++)e.setRenderTarget(this,s),e.clear(t,i,r);e.setRenderTarget(o)}},Aw=256,_2=3,x2=20,Jw=256,Qw=16,S2=3,E2=new F,M2=new Ye,qa=class n{constructor(e){this._renderer=e,this._cubeSize=0,this._sourceTarget=null,this._cubeCamera=new Ha(1,10,null),this._boxMesh=new lt(new qn(5,5,5),null),this._cubemapMaterial=null,this._equirectMaterial=null,this._blurMaterial=null,this._ggxMaterial=null,this._integrationMaterial=null}fromScene(e,t=0,i=.1,r=100,o={}){let{size:s=256,position:a=E2}=o,c=this._renderer;this._setSize(s);let l=this._allocateTarget(),u=this._getSourceTarget(!0);t>0&&(u.texture.mipmapsAutoUpdate=!1);let d=c.autoClear,f=c.autoClearColor,h=c.autoClearDepth,g=c.autoClearStencil,_=e.background;c.autoClear=!0,c.autoClearColor=!0,c.autoClearDepth=!0,c.autoClearStencil=!0,_===null&&(e.background=c.getClearColor(M2));let p=new Ha(i,r,u);return p.position.copy(a),p.update(c,e),c.autoClear=d,c.autoClearColor=f,c.autoClearDepth=h,c.autoClearStencil=g,e.background=_,t>0&&(u.texture.mipmapsAutoUpdate=!0,this._blur(l,t)),this._applyPMREM(l),l}fromEquirectangular(e,t=null){return this._fromTexture(e,t)}fromCubemap(e,t=null){return this._fromTexture(e,t)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=Nw(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=Dw(),this._compileMaterial(this._equirectMaterial))}dispose(){this._sourceTarget!==null&&this._sourceTarget.dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose(),this._blurMaterial!==null&&this._blurMaterial.dispose(),this._ggxMaterial!==null&&this._ggxMaterial.dispose(),this._integrationMaterial!==null&&this._integrationMaterial.dispose(),this._boxMesh.geometry.dispose()}static lodToRoughness(e,t){return t>0?1-Math.sqrt(1-e/t):0}_setSize(e){this._cubeSize=Math.max(Aw,o0(e))}_fromTexture(e,t){e.mapping===fs||e.mapping===Ga?this._setSize(e.image.length===0?Aw:e.image[0].width||e.image[0].image.width):this._setSize(e.image.width/4);let i=t||this._allocateTarget();return this._textureToCubemap(e),this._applyPMREM(i),i}_allocateTarget(){let e=this._cubeSize,t=Rw(e,!1,!1),i=Math.log2(e)-_2;for(let r=0;r<=i;r++)t.texture.mipmaps.push({width:e>>r,height:e>>r});return t.texture.name="PMREM",t.texture.isPMREMTexture=!0,t}_getSourceTarget(e=!1){let t=this._cubeSize,i=this._sourceTarget;return(i===null||i.width!==t||e&&i.depthBuffer===!1)&&(i!==null&&i.dispose(),this._sourceTarget=Rw(t,!0,e)),this._sourceTarget}_compileMaterial(e){this._boxMesh.material=e,this._renderer.compile(this._boxMesh,this._cubeCamera.children[0])}_renderCube(e,t,i){let r=this._boxMesh,o=this._cubeCamera;r.material=i,o.renderTarget=e,o.activeMipmapLevel=t;let s=e.width>>t;e.viewport.set(0,0,s,s),o.update(this._renderer,r),e.viewport.set(0,0,e.width,e.height)}_textureToCubemap(e){let t;e.mapping===fs||e.mapping===Ga?(this._cubemapMaterial===null&&(this._cubemapMaterial=Nw()),t=this._cubemapMaterial,t.uniforms.flipEnvMap.value=e.isRenderTargetTexture===!1?-1:1):(this._equirectMaterial===null&&(this._equirectMaterial=Dw()),t=this._equirectMaterial),t.uniforms.envMap.value=e,this._renderCube(this._getSourceTarget(),0,t)}_applyPMREM(e){this._ggxMaterial===null&&(this._ggxMaterial=b2(),this._integrationMaterial=w2());let t=this._cubeSize,i=e.texture.mipmaps.length-1,r=this._ggxMaterial.uniforms;r.envMap.value=this._sourceTarget.texture;let o=this._integrationMaterial.uniforms;o.envMap.value=this._sourceTarget.texture,o.sourceLod.value=Math.log2(t/Qw);for(let s=0;s<=i;s++){let a=n.lodToRoughness(s,i);if(s>i-S2)o.roughness.value=a,this._renderCube(e,s,this._integrationMaterial);else{let c=a>0?Math.log2(t)+.5*Math.log2(6/(Jw*Math.pow(a,4)))+.5:0;r.roughness.value=a,r.lodBias.value=c,this._renderCube(e,s,this._ggxMaterial)}}}_blur(e,t){this._blurMaterial===null&&(this._blurMaterial=T2());let i=this._blurMaterial,r=i.uniforms,o=this._sourceTarget;r.sigma.value=Math.min(t,Math.PI)/Math.SQRT2,r.envMap.value=o.texture,this._renderCube(e,0,i),r.envMap.value=e.texture,this._renderCube(o,0,i)}};function Rw(n,e,t){return new $l(n,{minFilter:Or,generateMipmaps:e,type:zi,colorSpace:hl,depthBuffer:t})}function ql(n,e,t){return new or({name:n,uniforms:e,vertexShader:Je.cube_vert,fragmentShader:t,side:xn,blending:us,depthTest:!1,depthWrite:!1})}function b2(){return ql("PMREMGGXConvolution",{envMap:{value:null},roughness:{value:0},lodBias:{value:0}},`

		#define GGX_SAMPLES ${Jw}u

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
	`)}function w2(){return ql("PMREMGGXIntegration",{envMap:{value:null},roughness:{value:0},sourceLod:{value:0},sourceSize:{value:Qw}},`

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
	`)}function T2(){return ql("PMREMSphericalGaussianBlur",{envMap:{value:null},sigma:{value:0}},`

		#define SAMPLES ${x2}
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
	`)}function Dw(){return ql("PMREMEquirectangularToCubemap",{envMap:{value:null}},`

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
	`)}function Nw(){return ql("PMREMCubemapToCubemap",{envMap:{value:null},flipEnvMap:{value:-1}},`

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float flipEnvMap;

		void main() {

			gl_FragColor = vec4( textureCube( envMap, vec3( flipEnvMap * vWorldDirection.x, vWorldDirection.yz ) ).rgb, 1.0 );

		}
	`)}function C2(n){let e=new WeakMap,t=new WeakMap,i=null;function r(f,h=!1){return f==null?null:h?s(f):o(f)}function o(f){if(f&&f.isTexture){let h=f.mapping;if(h===Th||h===Ch)if(e.has(f)){let g=e.get(f).texture;return a(g,f.mapping)}else{let g=f.image;if(g&&g.height>0){let _=new $l(g.height);return _.fromEquirectangularTexture(n,f),e.set(f,_),f.addEventListener("dispose",l),a(_.texture,f.mapping)}else return null}}return f}function s(f){if(f&&f.isTexture&&f.isPMREMTexture!==!0){let h=f.mapping,g=h===Th||h===Ch,_=h===fs||h===Ga;if(g||_){let p=t.get(f),m=p!==void 0?p.texture.pmremVersion:0;if(f.isRenderTargetTexture&&f.pmremVersion!==m)return i===null&&(i=new qa(n)),p=g?i.fromEquirectangular(f,p):i.fromCubemap(f,p),p.texture.pmremVersion=f.pmremVersion,t.set(f,p),p.texture;if(p!==void 0)return p.texture;{let S=f.image;return g&&S&&S.height>0||_&&S&&c(S)?(i===null&&(i=new qa(n)),p=g?i.fromEquirectangular(f):i.fromCubemap(f),p.texture.pmremVersion=f.pmremVersion,t.set(f,p),f.addEventListener("dispose",u),p.texture):null}}}return f}function a(f,h){return h===Th?f.mapping=fs:h===Ch&&(f.mapping=Ga),f}function c(f){let h=0,g=6;for(let _=0;_<g;_++)f[_]!==void 0&&h++;return h===g}function l(f){let h=f.target;h.removeEventListener("dispose",l);let g=e.get(h);g!==void 0&&(e.delete(h),g.dispose())}function u(f){let h=f.target;h.removeEventListener("dispose",u);let g=t.get(h);g!==void 0&&(t.delete(h),g.dispose())}function d(){e=new WeakMap,t=new WeakMap,i!==null&&(i.dispose(),i=null)}return{get:r,dispose:d}}function I2(n){let e={};function t(i){if(e[i]!==void 0)return e[i];let r=n.getExtension(i);return e[i]=r,r}return{has:function(i){return t(i)!==null},init:function(){t("EXT_color_buffer_float"),t("WEBGL_clip_cull_distance"),t("OES_texture_float_linear"),t("EXT_color_buffer_half_float"),t("WEBGL_multisampled_render_to_texture"),t("WEBGL_render_shared_exponent")},get:function(i){let r=t(i);return r===null&&ll("WebGLRenderer: "+i+" extension not supported."),r}}}function A2(n,e,t,i){let r={},o=new WeakMap,s=new FinalizationRegistry(g=>delete r[g]);function a(g){c(g.target)}function c(g){g.index!==null&&e.remove(g.index);for(let p in g.attributes)e.remove(g.attributes[p]);g.removeEventListener("dispose",a),delete r[g.id],s.unregister(g);let _=o.get(g);_&&(e.remove(_),o.delete(g)),i.releaseStatesOfGeometry(g),g.isInstancedBufferGeometry===!0&&delete g._maxInstanceCount,t.memory.geometries--}function l(g,_){return r[_.id]!==void 0||(_.addEventListener("dispose",a),r[_.id]=new WeakRef(_),s.register(_,_.id,_),t.memory.geometries++),_}function u(g){let _=g.attributes;for(let p in _)e.update(_[p],n.ARRAY_BUFFER)}function d(g){let _=g.index,p=g.attributes.position,m=0;if(p===void 0)return;let S=_!==null?_.array.length:p.array.length/3-1,I=p.count>=65535?_l:vl,w=new I(Math.ceil(S/3)*6,1),A=w.array;if(_!==null){let y=_.array;m=_.version;for(let E=0,k=0;E<S;E+=3){let P=y[E+0],L=y[E+1],U=y[E+2];A[k++]=P,A[k++]=L,A[k++]=L,A[k++]=U,A[k++]=U,A[k++]=P}}else{m=p.version;for(let y=0,E=0;y<S;y+=3){let k=y+0,P=y+1,L=y+2;A[E++]=k,A[E++]=P,A[E++]=P,A[E++]=L,A[E++]=L,A[E++]=k}}w.version=m;let C=o.get(g);C&&e.remove(C),o.set(g,w)}function f(g){let _=o.get(g);if(_){let p=g.index;p!==null&&_.version<p.version&&d(g)}else d(g);return o.get(g)}function h(){for(let g in r){let _=r[g].deref();_!==void 0&&c(_)}}return{get:l,update:u,getWireframeAttribute:f,dispose:h}}function R2(n,e,t){let i;function r(d){i=d}let o,s;function a(d){o=d.type,s=d.bytesPerElement}function c(d,f){n.drawElements(i,f,o,d*s),t.update(f,i,1)}function l(d,f,h){h!==0&&(n.drawElementsInstanced(i,f,o,d*s,h),t.update(f,i,h))}function u(d,f,h){if(h===0)return;e.get("WEBGL_multi_draw").multiDrawElementsWEBGL(i,f,0,o,d,0,h);let _=0;for(let p=0;p<h;p++)_+=f[p];t.update(_,i,1)}this.setMode=r,this.setIndex=a,this.render=c,this.renderInstances=l,this.renderMultiDraw=u}function D2(n){let e={geometries:0,textures:0},t={frame:0,calls:0,triangles:0,points:0,lines:0};function i(o,s,a){switch(t.calls++,s){case n.TRIANGLES:t.triangles+=a*(o/3);break;case n.LINES:t.lines+=a*(o/2);break;case n.LINE_STRIP:t.lines+=a*(o-1);break;case n.LINE_LOOP:t.lines+=a*o;break;case n.POINTS:t.points+=a*o;break;default:He("WebGLInfo: Unknown draw mode:",s);break}}function r(){t.calls=0,t.triangles=0,t.points=0,t.lines=0}return{memory:e,render:t,programs:null,autoReset:!0,reset:r,update:i}}function N2(n,e,t){let i=new WeakMap,r=new Lt;function o(s,a,c){let l=s.morphTargetInfluences,u=a.morphAttributes.position||a.morphAttributes.normal||a.morphAttributes.color,d=u!==void 0?u.length:0,f=i.get(a);if(f===void 0||f.count!==d){let P=function(){E.dispose(),i.delete(a),a.removeEventListener("dispose",P)};var h=P;f!==void 0&&f.texture.dispose();let g=a.morphAttributes.position!==void 0,_=a.morphAttributes.normal!==void 0,p=a.morphAttributes.color!==void 0,m=a.morphAttributes.position||[],S=a.morphAttributes.normal||[],I=a.morphAttributes.color||[],w=0;g===!0&&(w=1),_===!0&&(w=2),p===!0&&(w=3);let A=a.attributes.position.count*w,C=1;A>e.maxTextureSize&&(C=Math.ceil(A/e.maxTextureSize),A=e.maxTextureSize);let y=new Float32Array(A*C*4*d),E=new ml(y,A,C,d);E.type=xi,E.needsUpdate=!0;let k=w*4;for(let L=0;L<d;L++){let U=m[L],$=S[L],N=I[L],j=A*C*4*L;for(let Z=0;Z<U.count;Z++){let G=Z*k;g===!0&&(r.fromBufferAttribute(U,Z),y[j+G+0]=r.x,y[j+G+1]=r.y,y[j+G+2]=r.z,y[j+G+3]=0),_===!0&&(r.fromBufferAttribute($,Z),y[j+G+4]=r.x,y[j+G+5]=r.y,y[j+G+6]=r.z,y[j+G+7]=0),p===!0&&(r.fromBufferAttribute(N,Z),y[j+G+8]=r.x,y[j+G+9]=r.y,y[j+G+10]=r.z,y[j+G+11]=N.itemSize===4?r.w:1)}}f={count:d,texture:E,size:new et(A,C)},i.set(a,f),a.addEventListener("dispose",P)}if(s.isInstancedMesh===!0&&s.morphTexture!==null)c.getUniforms().setValue(n,"morphTexture",s.morphTexture,t);else{let g=0;for(let p=0;p<l.length;p++)g+=l[p];let _=a.morphTargetsRelative?1:1-g;c.getUniforms().setValue(n,"morphTargetBaseInfluence",_),c.getUniforms().setValue(n,"morphTargetInfluences",l)}c.getUniforms().setValue(n,"morphTargetsTexture",f.texture,t),c.getUniforms().setValue(n,"morphTargetsTextureSize",f.size)}return{update:o}}function P2(n,e,t,i,r){let o=new WeakMap;function s(l){let u=r.render.frame,d=l.geometry,f=e.get(l,d);if(o.get(f)!==u&&(e.update(f),o.set(f,u)),l.isInstancedMesh&&(l.hasEventListener("dispose",c)===!1&&l.addEventListener("dispose",c),o.get(l)!==u&&(t.update(l.instanceMatrix,n.ARRAY_BUFFER),l.instanceColor!==null&&t.update(l.instanceColor,n.ARRAY_BUFFER),o.set(l,u))),l.isSkinnedMesh){let h=l.skeleton;o.get(h)!==u&&(h.update(),o.set(h,u))}return f}function a(){o=new WeakMap}function c(l){let u=l.target;u.removeEventListener("dispose",c),i.releaseStatesOfObject(u),t.remove(u.instanceMatrix),u.instanceColor!==null&&t.remove(u.instanceColor)}return{update:s,dispose:a}}var O2={[Hv]:"LINEAR_TONE_MAPPING",[Vv]:"REINHARD_TONE_MAPPING",[zv]:"CINEON_TONE_MAPPING",[Ll]:"ACES_FILMIC_TONE_MAPPING",[jv]:"AGX_TONE_MAPPING",[Wv]:"NEUTRAL_TONE_MAPPING",[Gv]:"CUSTOM_TONE_MAPPING"};function L2(n,e,t,i,r,o){let s=new ni(e,t,{type:n,depthBuffer:r,stencilBuffer:o,samples:i?4:0,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,resolveDepthBuffer:!1,resolveStencilBuffer:!1}),a=null,c=null,l=null,u=new kn;u.setAttribute("position",new Ot([-1,3,0,-1,-1,0,3,-1,0],3)),u.setAttribute("uv",new Ot([0,2,0,0,2,0],2));let d=new dh({uniforms:{tDiffuse:{value:null}},vertexShader:`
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
			}`,depthTest:!1,depthWrite:!1}),f=new lt(u,d),h=new Ol(-1,1,1,-1,0,1),g=null,_=null,p=!1,m,S=null,I=[],w=!1;this.setSize=function(A,C){s.setSize(A,C),a!==null&&a.setSize(A,C),c!==null&&c.setSize(A,C);for(let y=0;y<I.length;y++){let E=I[y];E.setSize&&E.setSize(A,C)}},this.setEffects=function(A){I=A,w=I.length>0&&I[0].isRenderPass===!0;let C=s.width,y=s.height;I.length>0&&a===null&&(a=new ni(C,y,{type:zi,depthBuffer:!1,stencilBuffer:!1}),c=new ni(C,y,{type:zi,depthBuffer:!1,stencilBuffer:!1}));let E=r===!0&&I.some(k=>k.needsDepthTexture===!0);E!==(s.depthTexture!==null)&&(E===!0&&l===null&&(l=new Pr(C,y),o===!0&&(l.format=Lr,l.type=hs)),s.dispose(),s.depthTexture=E?l:null,s.resolveDepthBuffer=E,s.storeMultisampledDepthBuffer=E);for(let k=0;k<I.length;k++){let P=I[k];P.setSize&&P.setSize(C,y),E&&P.needsDepthTexture===!0&&P.setDepthTexture&&P.setDepthTexture(l)}},this.begin=function(A,C){if(p||A.toneMapping===sr&&I.length===0)return!1;if(S=C,C!==null){let y=C.width,E=C.height;(s.width!==y||s.height!==E)&&this.setSize(y,E)}return w===!1&&A.setRenderTarget(s),m=A.toneMapping,A.toneMapping=sr,!0},this.hasRenderPass=function(){return w},this.end=function(A,C){A.toneMapping=m,p=!0;let y=s,E=a;for(let k=0;k<I.length;k++){let P=I[k];P.enabled!==!1&&(P.render(A,E,y,C),P.needsSwap!==!1&&(y=E,E=E===a?c:a))}if(g!==A.outputColorSpace||_!==A.toneMapping){g=A.outputColorSpace,_=A.toneMapping,d.defines={},st.getTransfer(g)===xt&&(d.defines.SRGB_TRANSFER="");let k=O2[_];k&&(d.defines[k]=""),d.needsUpdate=!0}d.uniforms.tDiffuse.value=y.texture,A.setRenderTarget(S),A.render(f,h),S=null,p=!1},this.isCompositing=function(){return p},this.dispose=function(){s.dispose(),a!==null&&a.dispose(),c!==null&&c.dispose(),u.dispose(),d.dispose()}}var eT=new ln,tT=new Pr(1,1),nT=new wl(1),iT=new ml,rT=new lh,oT=new Ml,Pw=[],Ow=[],Lw=new Float32Array(16),Fw=new Float32Array(9),kw=new Float32Array(4);function Ya(n,e,t){let i=n[0];if(i<=0||i>0)return n;let r=e*t,o=Pw[r];if(o===void 0&&(o=new Float32Array(r),Pw[r]=o),e!==0){i.toArray(o,0);for(let s=1,a=0;s!==e;++s)a+=t,n[s].toArray(o,a)}return o}function Jt(n,e){if(n.length!==e.length)return!1;for(let t=0,i=n.length;t<i;t++)if(n[t]!==e[t])return!1;return!0}function Qt(n,e){for(let t=0,i=e.length;t<i;t++)n[t]=e[t]}function mp(n,e){let t=Ow[e];t===void 0&&(t=new Int32Array(e),Ow[e]=t);for(let i=0;i!==e;++i)t[i]=n.allocateTextureUnit();return t}function F2(n,e){let t=this.cache;t[0]!==e&&(n.uniform1f(this.addr,e),t[0]=e)}function k2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2f(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Jt(t,e))return;n.uniform2fv(this.addr,e),Qt(t,e)}}function U2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3f(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else if(e.r!==void 0)(t[0]!==e.r||t[1]!==e.g||t[2]!==e.b)&&(n.uniform3f(this.addr,e.r,e.g,e.b),t[0]=e.r,t[1]=e.g,t[2]=e.b);else{if(Jt(t,e))return;n.uniform3fv(this.addr,e),Qt(t,e)}}function B2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4f(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Jt(t,e))return;n.uniform4fv(this.addr,e),Qt(t,e)}}function H2(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Jt(t,e))return;n.uniformMatrix2fv(this.addr,!1,e),Qt(t,e)}else{if(Jt(t,i))return;kw.set(i),n.uniformMatrix2fv(this.addr,!1,kw),Qt(t,i)}}function V2(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Jt(t,e))return;n.uniformMatrix3fv(this.addr,!1,e),Qt(t,e)}else{if(Jt(t,i))return;Fw.set(i),n.uniformMatrix3fv(this.addr,!1,Fw),Qt(t,i)}}function z2(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Jt(t,e))return;n.uniformMatrix4fv(this.addr,!1,e),Qt(t,e)}else{if(Jt(t,i))return;Lw.set(i),n.uniformMatrix4fv(this.addr,!1,Lw),Qt(t,i)}}function G2(n,e){let t=this.cache;t[0]!==e&&(n.uniform1i(this.addr,e),t[0]=e)}function j2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2i(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Jt(t,e))return;n.uniform2iv(this.addr,e),Qt(t,e)}}function W2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3i(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(Jt(t,e))return;n.uniform3iv(this.addr,e),Qt(t,e)}}function $2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4i(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Jt(t,e))return;n.uniform4iv(this.addr,e),Qt(t,e)}}function q2(n,e){let t=this.cache;t[0]!==e&&(n.uniform1ui(this.addr,e),t[0]=e)}function Y2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2ui(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Jt(t,e))return;n.uniform2uiv(this.addr,e),Qt(t,e)}}function X2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3ui(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(Jt(t,e))return;n.uniform3uiv(this.addr,e),Qt(t,e)}}function Z2(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4ui(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Jt(t,e))return;n.uniform4uiv(this.addr,e),Qt(t,e)}}function gp(n){return n.version===0&&(n.compareFunction=t0,n.needsUpdate=!0),n}function K2(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r);let o;this.type===n.SAMPLER_2D_SHADOW?o=gp(tT):o=eT,t.setTexture2D(e||o,r)}function J2(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture3D(e||rT,r)}function Q2(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r);let o;this.type===n.SAMPLER_CUBE_SHADOW?o=gp(nT):o=oT,t.setTextureCube(e||o,r)}function ek(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture2DArray(e||iT,r)}function tk(n){switch(n){case 5126:return F2;case 35664:return k2;case 35665:return U2;case 35666:return B2;case 35674:return H2;case 35675:return V2;case 35676:return z2;case 5124:case 35670:return G2;case 35667:case 35671:return j2;case 35668:case 35672:return W2;case 35669:case 35673:return $2;case 5125:return q2;case 36294:return Y2;case 36295:return X2;case 36296:return Z2;case 35678:case 36198:case 36298:case 36306:case 35682:return K2;case 35679:case 36299:case 36307:return J2;case 35680:case 36300:case 36308:case 36293:return Q2;case 36289:case 36303:case 36311:case 36292:return ek}}function nk(n,e){n.uniform1fv(this.addr,e)}function ik(n,e){let t=Ya(e,this.size,2);n.uniform2fv(this.addr,t)}function rk(n,e){let t=Ya(e,this.size,3);n.uniform3fv(this.addr,t)}function ok(n,e){let t=Ya(e,this.size,4);n.uniform4fv(this.addr,t)}function sk(n,e){let t=Ya(e,this.size,4);n.uniformMatrix2fv(this.addr,!1,t)}function ak(n,e){let t=Ya(e,this.size,9);n.uniformMatrix3fv(this.addr,!1,t)}function ck(n,e){let t=Ya(e,this.size,16);n.uniformMatrix4fv(this.addr,!1,t)}function lk(n,e){n.uniform1iv(this.addr,e)}function uk(n,e){n.uniform2iv(this.addr,e)}function dk(n,e){n.uniform3iv(this.addr,e)}function fk(n,e){n.uniform4iv(this.addr,e)}function hk(n,e){n.uniform1uiv(this.addr,e)}function pk(n,e){n.uniform2uiv(this.addr,e)}function mk(n,e){n.uniform3uiv(this.addr,e)}function gk(n,e){n.uniform4uiv(this.addr,e)}function yk(n,e,t){let i=this.cache,r=e.length,o=mp(t,r);Jt(i,o)||(n.uniform1iv(this.addr,o),Qt(i,o));let s;this.type===n.SAMPLER_2D_SHADOW?s=gp(tT):s=eT;for(let a=0;a!==r;++a)t.setTexture2D(e[a]||s,o[a])}function vk(n,e,t){let i=this.cache,r=e.length,o=mp(t,r);Jt(i,o)||(n.uniform1iv(this.addr,o),Qt(i,o));for(let s=0;s!==r;++s)t.setTexture3D(e[s]||rT,o[s])}function _k(n,e,t){let i=this.cache,r=e.length,o=mp(t,r);Jt(i,o)||(n.uniform1iv(this.addr,o),Qt(i,o));let s;this.type===n.SAMPLER_CUBE_SHADOW?s=gp(nT):s=oT;for(let a=0;a!==r;++a)t.setTextureCube(e[a]||s,o[a])}function xk(n,e,t){let i=this.cache,r=e.length,o=mp(t,r);Jt(i,o)||(n.uniform1iv(this.addr,o),Qt(i,o));for(let s=0;s!==r;++s)t.setTexture2DArray(e[s]||iT,o[s])}function Sk(n){switch(n){case 5126:return nk;case 35664:return ik;case 35665:return rk;case 35666:return ok;case 35674:return sk;case 35675:return ak;case 35676:return ck;case 5124:case 35670:return lk;case 35667:case 35671:return uk;case 35668:case 35672:return dk;case 35669:case 35673:return fk;case 5125:return hk;case 36294:return pk;case 36295:return mk;case 36296:return gk;case 35678:case 36198:case 36298:case 36306:case 35682:return yk;case 35679:case 36299:case 36307:return vk;case 35680:case 36300:case 36308:case 36293:return _k;case 36289:case 36303:case 36311:case 36292:return xk}}var p0=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.setValue=tk(t.type)}},m0=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.size=t.size,this.setValue=Sk(t.type)}},g0=class{constructor(e){this.id=e,this.seq=[],this.map={}}setValue(e,t,i){let r=this.seq;for(let o=0,s=r.length;o!==s;++o){let a=r[o];a.setValue(e,t[a.id],i)}}},f0=/(\w+)(\])?(\[|\.)?/g;function Uw(n,e){n.seq.push(e),n.map[e.id]=e}function Ek(n,e,t){let i=n.name,r=i.length;for(f0.lastIndex=0;;){let o=f0.exec(i),s=f0.lastIndex,a=o[1],c=o[2]==="]",l=o[3];if(c&&(a=a|0),l===void 0||l==="["&&s+2===r){Uw(t,l===void 0?new p0(a,n,e):new m0(a,n,e));break}else{let d=t.map[a];d===void 0&&(d=new g0(a),Uw(t,d)),t=d}}}var $a=class{constructor(e,t){this.seq=[],this.map={};let i=e.getProgramParameter(t,e.ACTIVE_UNIFORMS);for(let s=0;s<i;++s){let a=e.getActiveUniform(t,s),c=e.getUniformLocation(t,a.name);Ek(a,c,this)}let r=[],o=[];for(let s of this.seq)s.type===e.SAMPLER_2D_SHADOW||s.type===e.SAMPLER_CUBE_SHADOW||s.type===e.SAMPLER_2D_ARRAY_SHADOW?r.push(s):o.push(s);r.length>0&&(this.seq=r.concat(o))}setValue(e,t,i,r){let o=this.map[t];o!==void 0&&o.setValue(e,i,r)}setOptional(e,t,i){let r=t[i];r!==void 0&&this.setValue(e,i,r)}static upload(e,t,i,r){for(let o=0,s=t.length;o!==s;++o){let a=t[o],c=i[a.id];c.needsUpdate!==!1&&a.setValue(e,c.value,r)}}static seqWithValue(e,t){let i=[];for(let r=0,o=e.length;r!==o;++r){let s=e[r];s.id in t&&i.push(s)}return i}};function Bw(n,e,t){let i=n.createShader(e);return n.shaderSource(i,t),n.compileShader(i),i}var Mk=37297,bk=0;function wk(n,e){let t=n.split(`
`),i=[],r=Math.max(e-6,0),o=Math.min(e+6,t.length);for(let s=r;s<o;s++){let a=s+1;i.push(`${a===e?">":" "} ${a}: ${t[s]}`)}return i.join(`
`)}var Hw=new Ve;function Tk(n){st._getMatrix(Hw,st.workingColorSpace,n);let e=`mat3( ${Hw.elements.map(t=>t.toFixed(4))} )`;switch(st.getTransfer(n)){case pl:return[e,"LinearTransferOETF"];case xt:return[e,"sRGBTransferOETF"];default:return ke("WebGLProgram: Unsupported color space: ",n),[e,"LinearTransferOETF"]}}function Vw(n,e,t){let i=n.getShaderParameter(e,n.COMPILE_STATUS),o=(n.getShaderInfoLog(e)||"").trim();if(i&&o==="")return"";let s=/ERROR: 0:(\d+)/.exec(o);if(s){let a=parseInt(s[1]);return t.toUpperCase()+`

`+o+`

`+wk(n.getShaderSource(e),a)}else return o}function Ck(n,e){let t=Tk(e);return[`vec4 ${n}( vec4 value ) {`,`	return ${t[1]}( vec4( ${t[0]} * value.rgb, value.a ) );`,"}"].join(`
`)}var Ik={[Hv]:"Linear",[Vv]:"Reinhard",[zv]:"Cineon",[Ll]:"ACESFilmic",[jv]:"AgX",[Wv]:"Neutral",[Gv]:"Custom"};function Ak(n,e){let t=Ik[e];return t===void 0?(ke("WebGLProgram: Unsupported toneMapping:",e),"vec3 "+n+"( vec3 color ) { return LinearToneMapping( color ); }"):"vec3 "+n+"( vec3 color ) { return "+t+"ToneMapping( color ); }"}var hp=new F;function Rk(){st.getLuminanceCoefficients(hp);let n=hp.x.toFixed(4),e=hp.y.toFixed(4),t=hp.z.toFixed(4);return["float luminance( const in vec3 rgb ) {",`	const vec3 weights = vec3( ${n}, ${e}, ${t} );`,"	return dot( weights, rgb );","}"].join(`
`)}function Dk(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":"",n.extensionMultiDraw?"#extension GL_ANGLE_multi_draw : require":""].filter(Wl).join(`
`)}function Nk(n){let e=[];for(let t in n){let i=n[t];i!==!1&&e.push("#define "+t+" "+i)}return e.join(`
`)}function Pk(n,e){let t={},i=n.getProgramParameter(e,n.ACTIVE_ATTRIBUTES);for(let r=0;r<i;r++){let o=n.getActiveAttrib(e,r),s=o.name,a=1;o.type===n.FLOAT_MAT2&&(a=2),o.type===n.FLOAT_MAT3&&(a=3),o.type===n.FLOAT_MAT4&&(a=4),t[s]={type:o.type,location:n.getAttribLocation(e,s),locationSize:a}}return t}function Wl(n){return n!==""}function zw(n,e){let t=e.numSpotLightShadows+e.numSpotLightMaps-e.numSpotLightShadowsWithMaps;return n.replace(/NUM_SUN_LIGHTS/g,e.numSunLights).replace(/NUM_DIR_LIGHTS/g,e.numDirLights).replace(/NUM_SPOT_LIGHTS/g,e.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,e.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,t).replace(/NUM_RECT_AREA_LIGHTS/g,e.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,e.numPointLights).replace(/NUM_HEMI_LIGHTS/g,e.numHemiLights).replace(/NUM_SUN_LIGHT_SHADOWS/g,e.numSunLightShadows).replace(/NUM_DIR_LIGHT_SHADOWS/g,e.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,e.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,e.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,e.numPointLightShadows).replace(/NUM_LIGHT_PROBE_GRIDS/g,e.numLightProbeGrids)}function Gw(n,e){return n.replace(/NUM_CLIPPING_PLANES/g,e.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,e.numClippingPlanes-e.numClipIntersection)}var Ok=/^[ \t]*#include +<([\w\d./]+)>/gm;function y0(n){return n.replace(Ok,Lk)}function Lk(n,e){let t=Je[e];if(t===void 0)throw new Error("THREE.WebGLProgram: Can not resolve #include <"+e+">");return y0(t)}var Fk=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function jw(n){return n.replace(Fk,kk)}function kk(n,e,t,i){let r="";for(let o=parseInt(e);o<parseInt(t);o++)r+=i.replace(/\[\s*i\s*\]/g,"[ "+o+" ]").replace(/UNROLLED_LOOP_INDEX/g,o);return r}function Ww(n){let e=`precision ${n.precision} float;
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
#define LOW_PRECISION`),e}var Uk={[ls]:"SHADOWMAP_TYPE_PCF",[Va]:"SHADOWMAP_TYPE_VSM"};function Bk(n){return Uk[n.shadowMapType]||"SHADOWMAP_TYPE_BASIC"}var Hk={[Ga]:"ENVMAP_MODE_REFRACTION"};function Vk(n){return n.envMap===!1?"ENVMAP_MODE_REFLECTION":Hk[n.envMapMode]||"ENVMAP_MODE_REFLECTION"}var zk={[wh]:"ENVMAP_BLENDING_MULTIPLY",[aw]:"ENVMAP_BLENDING_MIX",[cw]:"ENVMAP_BLENDING_ADD"};function Gk(n){return n.envMap===!1?"ENVMAP_BLENDING_NONE":zk[n.combine]||"ENVMAP_BLENDING_NONE"}function jk(n,e,t,i){let r=n.getContext(),o=t.defines,s=t.vertexShader,a=t.fragmentShader,c=Bk(t),l=t.envMapPMREM===!0?"ENVMAP_TYPE_PMREM":"ENVMAP_TYPE_CUBE",u=Vk(t),d=Gk(t),f=Dk(t),h=Nk(o),g=r.createProgram(),_,p,m=t.glslVersion?"#version "+t.glslVersion+`
`:"";t.isRawShaderMaterial?(_=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h].filter(Wl).join(`
`),_.length>0&&(_+=`
`),p=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h].filter(Wl).join(`
`),p.length>0&&(p+=`
`)):(_=[Ww(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h,t.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",t.batching?"#define USE_BATCHING":"",t.batchingColor?"#define USE_BATCHING_COLOR":"",t.instancing?"#define USE_INSTANCING":"",t.instancingColor?"#define USE_INSTANCING_COLOR":"",t.instancingMorph?"#define USE_INSTANCING_MORPH":"",t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.map?"#define USE_MAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+u:"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.displacementMap?"#define USE_DISPLACEMENTMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.mapUv?"#define MAP_UV "+t.mapUv:"",t.alphaMapUv?"#define ALPHAMAP_UV "+t.alphaMapUv:"",t.lightMapUv?"#define LIGHTMAP_UV "+t.lightMapUv:"",t.aoMapUv?"#define AOMAP_UV "+t.aoMapUv:"",t.emissiveMapUv?"#define EMISSIVEMAP_UV "+t.emissiveMapUv:"",t.bumpMapUv?"#define BUMPMAP_UV "+t.bumpMapUv:"",t.normalMapUv?"#define NORMALMAP_UV "+t.normalMapUv:"",t.displacementMapUv?"#define DISPLACEMENTMAP_UV "+t.displacementMapUv:"",t.metalnessMapUv?"#define METALNESSMAP_UV "+t.metalnessMapUv:"",t.roughnessMapUv?"#define ROUGHNESSMAP_UV "+t.roughnessMapUv:"",t.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+t.anisotropyMapUv:"",t.clearcoatMapUv?"#define CLEARCOATMAP_UV "+t.clearcoatMapUv:"",t.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+t.clearcoatNormalMapUv:"",t.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+t.clearcoatRoughnessMapUv:"",t.diffuseRoughnessMapUv?"#define DIFFUSE_ROUGHNESSMAP_UV "+t.diffuseRoughnessMapUv:"",t.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+t.iridescenceMapUv:"",t.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+t.iridescenceThicknessMapUv:"",t.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+t.sheenColorMapUv:"",t.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+t.sheenRoughnessMapUv:"",t.specularMapUv?"#define SPECULARMAP_UV "+t.specularMapUv:"",t.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+t.specularColorMapUv:"",t.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+t.specularIntensityMapUv:"",t.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+t.transmissionMapUv:"",t.thicknessMapUv?"#define THICKNESSMAP_UV "+t.thicknessMapUv:"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexNormals?"#define HAS_NORMAL":"",t.vertexColors?"#define USE_COLOR":"",t.vertexAlphas?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.flatShading?"#define FLAT_SHADED":"",t.skinning?"#define USE_SKINNING":"",t.morphTargets?"#define USE_MORPHTARGETS":"",t.morphNormals&&t.flatShading===!1?"#define USE_MORPHNORMALS":"",t.morphColors?"#define USE_MORPHCOLORS":"",t.morphTargetsCount>0?"#define MORPHTARGETS_TEXTURE_STRIDE "+t.morphTextureStride:"",t.morphTargetsCount>0?"#define MORPHTARGETS_COUNT "+t.morphTargetsCount:"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.sizeAttenuation?"#define USE_SIZEATTENUATION":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",t.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","#ifdef USE_INSTANCING_MORPH","	uniform sampler2D morphTexture;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(Wl).join(`
`),p=[Ww(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,h,t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.alphaToCoverage?"#define ALPHA_TO_COVERAGE":"",t.map?"#define USE_MAP":"",t.matcap?"#define USE_MATCAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+l:"",t.envMap?"#define "+u:"",t.envMap?"#define "+d:"",t.envMapPMREM?"#define ENVMAP_MAX_LOD "+t.envMapMaxLod+".0":"",t.envMapPMREM?"#define ENVMAP_SIZE "+t.envMapSize+".0":"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.packedNormalMap?"#define USE_PACKED_NORMALMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoat?"#define USE_CLEARCOAT":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.diffuseRoughness?"#define USE_DIFFUSE_ROUGHNESS":"",t.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",t.dispersion?"#define USE_DISPERSION":"",t.retroreflection?"#define USE_RETROREFLECTION":"",t.iridescence?"#define USE_IRIDESCENCE":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaTest?"#define USE_ALPHATEST":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.sheen?"#define USE_SHEEN":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexColors||t.instancingColor?"#define USE_COLOR":"",t.vertexAlphas||t.batchingColor?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.gradientMap?"#define USE_GRADIENTMAP":"",t.flatShading?"#define FLAT_SHADED":"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",t.decodeVideoTextureEmissive?"#define DECODE_VIDEO_TEXTURE_EMISSIVE":"",t.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",t.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",t.toneMapping!==sr?"#define TONE_MAPPING":"",t.toneMapping!==sr?Je.tonemapping_pars_fragment:"",t.toneMapping!==sr?Ak("toneMapping",t.toneMapping):"",t.dithering?"#define DITHERING":"",t.opaque?"#define OPAQUE":"",Je.colorspace_pars_fragment,Ck("linearToOutputTexel",t.outputColorSpace),Rk(),t.useDepthPacking?"#define DEPTH_PACKING "+t.depthPacking:"",`
`].filter(Wl).join(`
`)),s=y0(s),s=zw(s,t),s=Gw(s,t),a=y0(a),a=zw(a,t),a=Gw(a,t),s=jw(s),a=jw(a),t.isRawShaderMaterial!==!0&&(m=`#version 300 es
`,_=[f,"#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+_,p=["#define varying in",t.glslVersion===n0?"":"layout(location = 0) out highp vec4 pc_fragColor;",t.glslVersion===n0?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+p);let S=m+_+s,I=m+p+a,w=Bw(r,r.VERTEX_SHADER,S),A=Bw(r,r.FRAGMENT_SHADER,I);r.attachShader(g,w),r.attachShader(g,A),t.index0AttributeName!==void 0?r.bindAttribLocation(g,0,t.index0AttributeName):t.hasPositionAttribute===!0&&r.bindAttribLocation(g,0,"position"),r.linkProgram(g);function C(P){if(n.debug.checkShaderErrors){let L=r.getProgramInfoLog(g)||"",U=r.getShaderInfoLog(w)||"",$=r.getShaderInfoLog(A)||"",N=L.trim(),j=U.trim(),Z=$.trim(),G=!0,se=!0;if(r.getProgramParameter(g,r.LINK_STATUS)===!1)if(G=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(r,g,w,A);else{let q=Vw(r,w,"vertex"),T=Vw(r,A,"fragment");He("WebGLProgram: Shader Error "+r.getError()+" - VALIDATE_STATUS "+r.getProgramParameter(g,r.VALIDATE_STATUS)+`

Material Name: `+P.name+`
Material Type: `+P.type+`

Program Info Log: `+N+`
`+q+`
`+T)}else N!==""?ke("WebGLProgram: Program Info Log:",N):(j===""||Z==="")&&(se=!1);se&&(P.diagnostics={runnable:G,programLog:N,vertexShader:{log:j,prefix:_},fragmentShader:{log:Z,prefix:p}})}r.deleteShader(w),r.deleteShader(A),y=new $a(r,g),E=Pk(r,g)}let y;this.getUniforms=function(){return y===void 0&&C(this),y};let E;this.getAttributes=function(){return E===void 0&&C(this),E};let k=t.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return k===!1&&(k=r.getProgramParameter(g,Mk)),k},this.destroy=function(){i.releaseStatesOfProgram(this),r.deleteProgram(g),this.program=void 0},this.type=t.shaderType,this.name=t.shaderName,this.id=bk++,this.cacheKey=e,this.usedTimes=1,this.program=g,this.vertexShader=w,this.fragmentShader=A,this}var Wk=0,v0=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(e,t,i){let r=this._getShaderCacheForMaterial(e);return r.has(t)===!1&&(r.add(t),t.usedTimes++),r.has(i)===!1&&(r.add(i),i.usedTimes++),this}remove(e){let t=this.materialCache.get(e);for(let i of t)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(e),this}getVertexShaderStage(e){return this._getShaderStage(e.vertexShader)}getFragmentShaderStage(e){return this._getShaderStage(e.fragmentShader)}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(e){let t=this.materialCache,i=t.get(e);return i===void 0&&(i=new Set,t.set(e,i)),i}_getShaderStage(e){let t=this.shaderCache,i=t.get(e);return i===void 0&&(i=new _0(e),t.set(e,i)),i}},_0=class{constructor(e){this.id=Wk++,this.code=e,this.usedTimes=0}};function $k(n){return n===yo||n===Vl||n===zl}function qk(n,e,t,i,r,o){let s=new gl,a=new v0,c=new Set,l=[],u=new Map,d=i.logarithmicDepthBuffer,f={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distance",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function h(y){return c.add(y),y===0?"uv":`uv${y}`}function g(y,E,k,P,L,U){let $=P.fog,N=L.geometry,j=y.isMeshStandardMaterial||y.isMeshLambertMaterial||y.isMeshPhongMaterial?P.environment:null,Z=y.isMeshStandardMaterial||y.isMeshLambertMaterial&&!y.envMap||y.isMeshPhongMaterial&&!y.envMap,G=e.get(y.envMap||j,Z),se=f[y.type],q=i.precision;y.precision!==null&&(q=i.getMaxPrecision(y.precision),q!==y.precision&&ke("WebGLProgram.getParameters:",y.precision,"not supported, using",q,"instead."));let T=N.morphAttributes.position||N.morphAttributes.normal||N.morphAttributes.color,b=T!==void 0?T.length:0,ee=0;N.morphAttributes.position!==void 0&&(ee=1),N.morphAttributes.normal!==void 0&&(ee=2),N.morphAttributes.color!==void 0&&(ee=3);let le,H,te,ie;if(se){let Se=cr[se];le=Se.vertexShader,H=Se.fragmentShader}else{le=y.vertexShader,H=y.fragmentShader;let Se=a.getVertexShaderStage(y),Et=a.getFragmentShaderStage(y);a.update(y,Se,Et),te=Se.id,ie=Et.id}let re=n.getRenderTarget(),ne=n.state.buffers.depth.getReversed(),be=L.isInstancedMesh===!0,$e=L.isBatchedMesh===!0,xe=!!y.map,Le=!!y.matcap,ze=!!G,we=ze&&G.isPMREMTexture===!0,ft=!!y.aoMap,ht=!!y.lightMap,It=!!y.bumpMap&&y.wireframe===!1,ut=!!y.normalMap,en=!!y.displacementMap,St=!!y.emissiveMap,Un=!!y.metalnessMap,Bn=!!y.roughnessMap,Hn=y.anisotropy>0,O=y.clearcoat>0,Vn=y.diffuseRoughness>0,Tt=y.dispersion>0,At=y.retroreflectivity>0,_e=y.iridescence>0,Ut=y.sheen>0,Pe=y.transmission>0,Ue=Hn&&!!y.anisotropyMap,M=O&&!!y.clearcoatMap,v=O&&!!y.clearcoatNormalMap,V=O&&!!y.clearcoatRoughnessMap,ae=Vn&&!!y.diffuseRoughnessMap,Q=_e&&!!y.iridescenceMap,de=_e&&!!y.iridescenceThicknessMap,ye=Ut&&!!y.sheenColorMap,X=Ut&&!!y.sheenRoughnessMap,K=!!y.specularMap,pe=!!y.specularColorMap,R=!!y.specularIntensityMap,J=Pe&&!!y.transmissionMap,Y=Pe&&!!y.thicknessMap,me=!!y.gradientMap,ue=!!y.alphaMap,fe=y.alphaTest>0,De=!!y.alphaHash,Ze=!!y.extensions,ce=sr;y.toneMapped&&(re===null||re.isXRRenderTarget===!0)&&(ce=n.toneMapping);let Oe=we?G.isCompressedCubeTexture?G.image[0].mipmaps:G.mipmaps:null,Xe={shaderID:se,shaderType:y.type,shaderName:y.name,vertexShader:le,fragmentShader:H,defines:y.defines,customVertexShaderID:te,customFragmentShaderID:ie,isRawShaderMaterial:y.isRawShaderMaterial===!0,glslVersion:y.glslVersion,precision:q,batching:$e,batchingColor:$e&&L._colorsTexture!==null,instancing:be,instancingColor:be&&L.instanceColor!==null,instancingMorph:be&&L.morphTexture!==null,outputColorSpace:re===null?n.outputColorSpace:re.isXRRenderTarget===!0?re.texture.colorSpace:st.workingColorSpace,alphaToCoverage:!!y.alphaToCoverage,map:xe,matcap:Le,envMap:ze,envMapMode:ze&&G.mapping,envMapPMREM:we,envMapMaxLod:we?Oe.length-1:null,envMapSize:we?Oe[0].width:null,aoMap:ft,lightMap:ht,bumpMap:It,normalMap:ut,displacementMap:en,emissiveMap:St,normalMapObjectSpace:ut&&y.normalMapType===dw,normalMapTangentSpace:ut&&y.normalMapType===Gl,packedNormalMap:ut&&y.normalMapType===Gl&&$k(y.normalMap.format),metalnessMap:Un,roughnessMap:Bn,anisotropy:Hn,anisotropyMap:Ue,clearcoat:O,clearcoatMap:M,clearcoatNormalMap:v,clearcoatRoughnessMap:V,diffuseRoughness:Vn,diffuseRoughnessMap:ae,dispersion:Tt,retroreflection:At,iridescence:_e,iridescenceMap:Q,iridescenceThicknessMap:de,sheen:Ut,sheenColorMap:ye,sheenRoughnessMap:X,specularMap:K,specularColorMap:pe,specularIntensityMap:R,transmission:Pe,transmissionMap:J,thicknessMap:Y,gradientMap:me,opaque:y.transparent===!1&&y.blending===za&&y.alphaToCoverage===!1,alphaMap:ue,alphaTest:fe,alphaHash:De,combine:y.combine,mapUv:xe&&h(y.map.channel),aoMapUv:ft&&h(y.aoMap.channel),lightMapUv:ht&&h(y.lightMap.channel),bumpMapUv:It&&h(y.bumpMap.channel),normalMapUv:ut&&h(y.normalMap.channel),displacementMapUv:en&&h(y.displacementMap.channel),emissiveMapUv:St&&h(y.emissiveMap.channel),metalnessMapUv:Un&&h(y.metalnessMap.channel),roughnessMapUv:Bn&&h(y.roughnessMap.channel),anisotropyMapUv:Ue&&h(y.anisotropyMap.channel),clearcoatMapUv:M&&h(y.clearcoatMap.channel),clearcoatNormalMapUv:v&&h(y.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:V&&h(y.clearcoatRoughnessMap.channel),diffuseRoughnessMapUv:ae&&h(y.diffuseRoughnessMap.channel),iridescenceMapUv:Q&&h(y.iridescenceMap.channel),iridescenceThicknessMapUv:de&&h(y.iridescenceThicknessMap.channel),sheenColorMapUv:ye&&h(y.sheenColorMap.channel),sheenRoughnessMapUv:X&&h(y.sheenRoughnessMap.channel),specularMapUv:K&&h(y.specularMap.channel),specularColorMapUv:pe&&h(y.specularColorMap.channel),specularIntensityMapUv:R&&h(y.specularIntensityMap.channel),transmissionMapUv:J&&h(y.transmissionMap.channel),thicknessMapUv:Y&&h(y.thicknessMap.channel),alphaMapUv:ue&&h(y.alphaMap.channel),vertexTangents:!!N.attributes.tangent&&(ut||Hn),vertexNormals:!!N.attributes.normal,vertexColors:y.vertexColors,vertexAlphas:y.vertexColors===!0&&!!N.attributes.color&&N.attributes.color.itemSize===4,pointsUvs:L.isPoints===!0&&!!N.attributes.uv&&(xe||ue),fog:!!$,useFog:y.fog===!0,fogExp2:!!$&&$.isFogExp2,flatShading:y.wireframe===!1&&(y.flatShading===!0||N.attributes.normal===void 0&&ut===!1&&(y.isMeshLambertMaterial||y.isMeshPhongMaterial||y.isMeshStandardMaterial||y.isMeshPhysicalMaterial)),sizeAttenuation:y.sizeAttenuation===!0,logarithmicDepthBuffer:d,reversedDepthBuffer:ne,skinning:L.isSkinnedMesh===!0,hasPositionAttribute:N.attributes.position!==void 0,morphTargets:N.morphAttributes.position!==void 0,morphNormals:N.morphAttributes.normal!==void 0,morphColors:N.morphAttributes.color!==void 0,morphTargetsCount:b,morphTextureStride:ee,numSunLights:E.sun.length,numDirLights:E.directional.length,numPointLights:E.point.length,numSpotLights:E.spot.length,numSpotLightMaps:E.spotLightMap.length,numRectAreaLights:E.rectArea.length,numHemiLights:E.hemi.length,numSunLightShadows:E.sunShadowMap.length,numDirLightShadows:E.directionalShadowMap.length,numPointLightShadows:E.pointShadowMap.length,numSpotLightShadows:E.spotShadowMap.length,numSpotLightShadowsWithMaps:E.numSpotLightShadowsWithMaps,numLightProbes:E.numLightProbes,numLightProbeGrids:U.filter(Se=>Se.texture!==null).length,numClippingPlanes:o.numPlanes,numClipIntersection:o.numIntersection,dithering:y.dithering,shadowMapEnabled:n.shadowMap.enabled&&k.length>0,shadowMapType:n.shadowMap.type,toneMapping:ce,decodeVideoTexture:xe&&y.map.isVideoTexture===!0&&st.getTransfer(y.map.colorSpace)===xt,decodeVideoTextureEmissive:St&&y.emissiveMap.isVideoTexture===!0&&st.getTransfer(y.emissiveMap.colorSpace)===xt,premultipliedAlpha:y.premultipliedAlpha,doubleSided:y.side===si,flipSided:y.side===xn,useDepthPacking:y.depthPacking>=0,depthPacking:y.depthPacking||0,index0AttributeName:y.index0AttributeName,extensionClipCullDistance:Ze&&y.extensions.clipCullDistance===!0&&t.has("WEBGL_clip_cull_distance"),extensionMultiDraw:(Ze&&y.extensions.multiDraw===!0||$e)&&t.has("WEBGL_multi_draw"),rendererExtensionParallelShaderCompile:t.has("KHR_parallel_shader_compile"),customProgramCacheKey:y.customProgramCacheKey()};return Xe.vertexUv1s=c.has(1),Xe.vertexUv2s=c.has(2),Xe.vertexUv3s=c.has(3),c.clear(),Xe}function _(y){let E=[];if(y.shaderID?E.push(y.shaderID):(E.push(y.customVertexShaderID),E.push(y.customFragmentShaderID)),y.defines!==void 0)for(let k in y.defines)E.push(k),E.push(y.defines[k]);return y.isRawShaderMaterial===!1&&(p(E,y),m(E,y),E.push(n.outputColorSpace)),E.push(y.customProgramCacheKey),E.join()}function p(y,E){y.push(E.precision),y.push(E.outputColorSpace),y.push(E.envMapMode),y.push(E.envMapPMREM),y.push(E.envMapMaxLod),y.push(E.envMapSize),y.push(E.mapUv),y.push(E.alphaMapUv),y.push(E.lightMapUv),y.push(E.aoMapUv),y.push(E.bumpMapUv),y.push(E.normalMapUv),y.push(E.displacementMapUv),y.push(E.emissiveMapUv),y.push(E.metalnessMapUv),y.push(E.roughnessMapUv),y.push(E.anisotropyMapUv),y.push(E.clearcoatMapUv),y.push(E.clearcoatNormalMapUv),y.push(E.clearcoatRoughnessMapUv),y.push(E.diffuseRoughnessMapUv),y.push(E.iridescenceMapUv),y.push(E.iridescenceThicknessMapUv),y.push(E.sheenColorMapUv),y.push(E.sheenRoughnessMapUv),y.push(E.specularMapUv),y.push(E.specularColorMapUv),y.push(E.specularIntensityMapUv),y.push(E.transmissionMapUv),y.push(E.thicknessMapUv),y.push(E.combine),y.push(E.fogExp2),y.push(E.sizeAttenuation),y.push(E.morphTargetsCount),y.push(E.numSunLights),y.push(E.numDirLights),y.push(E.numPointLights),y.push(E.numSpotLights),y.push(E.numSpotLightMaps),y.push(E.numHemiLights),y.push(E.numRectAreaLights),y.push(E.numSunLightShadows),y.push(E.numDirLightShadows),y.push(E.numPointLightShadows),y.push(E.numSpotLightShadows),y.push(E.numSpotLightShadowsWithMaps),y.push(E.numLightProbes),y.push(E.numLightProbeGrids),y.push(E.shadowMapType),y.push(E.toneMapping),y.push(E.numClippingPlanes),y.push(E.numClipIntersection),y.push(E.depthPacking)}function m(y,E){s.disableAll(),E.instancing&&s.enable(0),E.instancingColor&&s.enable(1),E.instancingMorph&&s.enable(2),E.matcap&&s.enable(3),E.envMap&&s.enable(4),E.normalMapObjectSpace&&s.enable(5),E.normalMapTangentSpace&&s.enable(6),E.clearcoat&&s.enable(7),E.iridescence&&s.enable(8),E.alphaTest&&s.enable(9),E.vertexColors&&s.enable(10),E.vertexAlphas&&s.enable(11),E.vertexUv1s&&s.enable(12),E.vertexUv2s&&s.enable(13),E.vertexUv3s&&s.enable(14),E.vertexTangents&&s.enable(15),E.anisotropy&&s.enable(16),E.alphaHash&&s.enable(17),E.batching&&s.enable(18),E.dispersion&&s.enable(19),E.retroreflection&&s.enable(24),E.diffuseRoughness&&s.enable(25),E.batchingColor&&s.enable(20),E.gradientMap&&s.enable(21),E.packedNormalMap&&s.enable(22),E.vertexNormals&&s.enable(23),y.push(s.mask),s.disableAll(),E.fog&&s.enable(0),E.useFog&&s.enable(1),E.flatShading&&s.enable(2),E.logarithmicDepthBuffer&&s.enable(3),E.reversedDepthBuffer&&s.enable(4),E.skinning&&s.enable(5),E.morphTargets&&s.enable(6),E.morphNormals&&s.enable(7),E.morphColors&&s.enable(8),E.premultipliedAlpha&&s.enable(9),E.shadowMapEnabled&&s.enable(10),E.doubleSided&&s.enable(11),E.flipSided&&s.enable(12),E.useDepthPacking&&s.enable(13),E.dithering&&s.enable(14),E.transmission&&s.enable(15),E.sheen&&s.enable(16),E.opaque&&s.enable(17),E.pointsUvs&&s.enable(18),E.decodeVideoTexture&&s.enable(19),E.decodeVideoTextureEmissive&&s.enable(20),E.alphaToCoverage&&s.enable(21),E.numLightProbeGrids>0&&s.enable(22),E.hasPositionAttribute&&s.enable(23),y.push(s.mask)}function S(y){let E=f[y.type],k;if(E){let P=cr[E];k=Tw.clone(P.uniforms)}else k=y.uniforms;return k}function I(y,E){let k=u.get(E);return k!==void 0?++k.usedTimes:(k=new jk(n,E,y,r),l.push(k),u.set(E,k)),k}function w(y){if(--y.usedTimes===0){let E=l.indexOf(y);l[E]=l[l.length-1],l.pop(),u.delete(y.cacheKey),y.destroy()}}function A(y){a.remove(y)}function C(){a.dispose()}return{getParameters:g,getProgramCacheKey:_,getUniforms:S,acquireProgram:I,releaseProgram:w,releaseShaderCache:A,programs:l,dispose:C}}function Yk(){let n=new WeakMap;function e(s){return n.has(s)}function t(s){let a=n.get(s);return a===void 0&&(a={},n.set(s,a)),a}function i(s){n.delete(s)}function r(s,a,c){n.get(s)[a]=c}function o(){n=new WeakMap}return{has:e,get:t,remove:i,update:r,dispose:o}}function Xk(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.material.id!==e.material.id?n.material.id-e.material.id:n.materialVariant!==e.materialVariant?n.materialVariant-e.materialVariant:n.z!==e.z?n.z-e.z:n.id-e.id}function $w(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.z!==e.z?e.z-n.z:n.id-e.id}function qw(){let n=[],e=0,t=[],i=[],r=[];function o(){e=0,t.length=0,i.length=0,r.length=0}function s(f){let h=0;return f.isInstancedMesh&&(h+=2),f.isSkinnedMesh&&(h+=1),h}function a(f,h,g,_,p,m){let S=n[e];return S===void 0?(S={id:f.id,object:f,geometry:h,material:g,materialVariant:s(f),groupOrder:_,renderOrder:f.renderOrder,z:p,group:m},n[e]=S):(S.id=f.id,S.object=f,S.geometry=h,S.material=g,S.materialVariant=s(f),S.groupOrder=_,S.renderOrder=f.renderOrder,S.z=p,S.group=m),e++,S}function c(f,h,g,_,p,m,S){S.reversedDepth===!0&&(p=-p);let I=a(f,h,g,_,p,m);g.transmission>0?i.push(I):g.transparent===!0?r.push(I):t.push(I)}function l(f,h,g,_,p,m){let S=a(f,h,g,_,p,m);g.transmission>0?i.unshift(S):g.transparent===!0?r.unshift(S):t.unshift(S)}function u(f,h){t.length>1&&t.sort(f||Xk),i.length>1&&i.sort(h||$w),r.length>1&&r.sort(h||$w)}function d(){for(let f=e,h=n.length;f<h;f++){let g=n[f];if(g.id===null)break;g.id=null,g.object=null,g.geometry=null,g.material=null,g.group=null}}return{opaque:t,transmissive:i,transparent:r,init:o,push:c,unshift:l,finish:d,sort:u}}function Zk(){let n=new WeakMap;function e(i,r){let o=n.get(i),s;return o===void 0?(s=new qw,n.set(i,[s])):r>=o.length?(s=new qw,o.push(s)):s=o[r],s}function t(){n=new WeakMap}return{get:e,dispose:t}}function Kk(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"SunLight":case"DirectionalLight":t={direction:new F,color:new Ye};break;case"SpotLight":t={position:new F,direction:new F,color:new Ye,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":t={position:new F,color:new Ye,distance:0,decay:0};break;case"HemisphereLight":t={direction:new F,skyColor:new Ye,groundColor:new Ye};break;case"RectAreaLight":t={color:new Ye,position:new F,halfWidth:new F,halfHeight:new F};break}return n[e.id]=t,t}}}function Jk(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"SunLight":case"DirectionalLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new et};break;case"SpotLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new et};break;case"PointLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new et,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[e.id]=t,t}}}var Qk=0;function eU(n,e){return(e.castShadow?2:0)-(n.castShadow?2:0)+(e.map?1:0)-(n.map?1:0)}function tU(n){let e=new Kk,t=Jk(),i={version:0,hash:{sunLength:-1,directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numSunShadows:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],sun:[],sunShadow:[],sunShadowMap:[],sunShadowMatrix:[],sunShadowCascade:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let l=0;l<9;l++)i.probe.push(new F);let r=new F,o=new wt,s=new wt;function a(l){let u=0,d=0,f=0;for(let U=0;U<9;U++)i.probe[U].set(0,0,0);let h=0,g=0,_=0,p=0,m=0,S=0,I=0,w=0,A=0,C=0,y=0,E=0,k=0,P=0;l.sort(eU);for(let U=0,$=l.length;U<$;U++){let N=l[U],j=N.color,Z=N.intensity,G=N.distance,se=null;if(N.shadow&&N.shadow.map&&(N.shadow.map.texture.format===yo?se=N.shadow.map.texture:se=N.shadow.map.depthTexture||N.shadow.map.texture),N.isAmbientLight)u+=j.r*Z,d+=j.g*Z,f+=j.b*Z;else if(N.isLightProbe){for(let q=0;q<9;q++)i.probe[q].addScaledVector(N.sh.coefficients[q],Z);P++}else if(N.isSunLight){let q=e.get(N);if(q.color.copy(N.color).multiplyScalar(N.intensity),N.castShadow){let T=N.shadow,b=t.get(N);b.shadowIntensity=T.intensity,b.shadowBias=T.bias,b.shadowNormalBias=T.normalBias,b.shadowRadius=T.radius,b.shadowMapSize.copy(T.mapSize).multiply(T.getFrameExtents()),i.sunShadow[g]=b,i.sunShadowMap[g]=se;let ee=T.getViewportCount();for(let le=0;le<ee;le++)i.sunShadowMatrix[_+le]=T.getMatrix(le),i.sunShadowCascade[_+le]=T._cascadeData[le];_+=ee,g++}i.sun[h]=q,h++}else if(N.isDirectionalLight){let q=e.get(N);if(q.color.copy(N.color).multiplyScalar(N.intensity),N.castShadow){let T=N.shadow,b=t.get(N);b.shadowIntensity=T.intensity,b.shadowBias=T.bias,b.shadowNormalBias=T.normalBias,b.shadowRadius=T.radius,b.shadowMapSize=T.mapSize,i.directionalShadow[p]=b,i.directionalShadowMap[p]=se,i.directionalShadowMatrix[p]=N.shadow.matrix,A++}i.directional[p]=q,p++}else if(N.isSpotLight){let q=e.get(N);q.position.setFromMatrixPosition(N.matrixWorld),q.color.copy(j).multiplyScalar(Z),q.distance=G,q.coneCos=Math.cos(N.angle),q.penumbraCos=Math.cos(N.angle*(1-N.penumbra)),q.decay=N.decay,i.spot[S]=q;let T=N.shadow;if(N.map&&(i.spotLightMap[E]=N.map,E++,T.updateMatrices(N),N.castShadow&&k++),i.spotLightMatrix[S]=T.matrix,N.castShadow){let b=t.get(N);b.shadowIntensity=T.intensity,b.shadowBias=T.bias,b.shadowNormalBias=T.normalBias,b.shadowRadius=T.radius,b.shadowMapSize=T.mapSize,i.spotShadow[S]=b,i.spotShadowMap[S]=se,y++}S++}else if(N.isRectAreaLight){let q=e.get(N);q.color.copy(j).multiplyScalar(Z),q.halfWidth.set(N.width*.5,0,0),q.halfHeight.set(0,N.height*.5,0),i.rectArea[I]=q,I++}else if(N.isPointLight){let q=e.get(N);if(q.color.copy(N.color).multiplyScalar(N.intensity),q.distance=N.distance,q.decay=N.decay,N.castShadow){let T=N.shadow,b=t.get(N);b.shadowIntensity=T.intensity,b.shadowBias=T.bias,b.shadowNormalBias=T.normalBias,b.shadowRadius=T.radius,b.shadowMapSize=T.mapSize,b.shadowCameraNear=T.camera.near,b.shadowCameraFar=T.camera.far,i.pointShadow[m]=b,i.pointShadowMap[m]=se,i.pointShadowMatrix[m]=N.shadow.matrix,C++}i.point[m]=q,m++}else if(N.isHemisphereLight){let q=e.get(N);q.skyColor.copy(N.color).multiplyScalar(Z),q.groundColor.copy(N.groundColor).multiplyScalar(Z),i.hemi[w]=q,w++}}I>0&&(n.has("OES_texture_float_linear")===!0?(i.rectAreaLTC1=Ee.LTC_FLOAT_1,i.rectAreaLTC2=Ee.LTC_FLOAT_2):(i.rectAreaLTC1=Ee.LTC_HALF_1,i.rectAreaLTC2=Ee.LTC_HALF_2)),i.ambient[0]=u,i.ambient[1]=d,i.ambient[2]=f;let L=i.hash;(L.sunLength!==h||L.directionalLength!==p||L.pointLength!==m||L.spotLength!==S||L.rectAreaLength!==I||L.hemiLength!==w||L.numSunShadows!==g||L.numDirectionalShadows!==A||L.numPointShadows!==C||L.numSpotShadows!==y||L.numSpotMaps!==E||L.numLightProbes!==P)&&(i.sun.length=h,i.directional.length=p,i.spot.length=S,i.rectArea.length=I,i.point.length=m,i.hemi.length=w,i.sunShadow.length=g,i.sunShadowMap.length=g,i.sunShadowMatrix.length=_,i.sunShadowCascade.length=_,i.directionalShadow.length=A,i.directionalShadowMap.length=A,i.directionalShadowMatrix.length=A,i.pointShadow.length=C,i.pointShadowMap.length=C,i.pointShadowMatrix.length=C,i.spotShadow.length=y,i.spotShadowMap.length=y,i.spotLightMatrix.length=y+E-k,i.spotLightMap.length=E,i.numSpotLightShadowsWithMaps=k,i.numLightProbes=P,L.sunLength=h,L.directionalLength=p,L.pointLength=m,L.spotLength=S,L.rectAreaLength=I,L.hemiLength=w,L.numSunShadows=g,L.numDirectionalShadows=A,L.numPointShadows=C,L.numSpotShadows=y,L.numSpotMaps=E,L.numLightProbes=P,i.version=Qk++)}function c(l,u){let d=0,f=0,h=0,g=0,_=0,p=0,m=u.matrixWorldInverse;for(let S=0,I=l.length;S<I;S++){let w=l[S];if(w.isSunLight){let A=i.sun[d];A.direction.setFromMatrixPosition(w.matrixWorld),A.direction.transformDirection(m),d++}else if(w.isDirectionalLight){let A=i.directional[f];A.direction.setFromMatrixPosition(w.matrixWorld),r.setFromMatrixPosition(w.target.matrixWorld),A.direction.sub(r),A.direction.transformDirection(m),f++}else if(w.isSpotLight){let A=i.spot[g];A.position.setFromMatrixPosition(w.matrixWorld),A.position.applyMatrix4(m),A.direction.setFromMatrixPosition(w.matrixWorld),r.setFromMatrixPosition(w.target.matrixWorld),A.direction.sub(r),A.direction.transformDirection(m),g++}else if(w.isRectAreaLight){let A=i.rectArea[_];A.position.setFromMatrixPosition(w.matrixWorld),A.position.applyMatrix4(m),s.identity(),o.copy(w.matrixWorld),o.premultiply(m),s.extractRotation(o),A.halfWidth.set(w.width*.5,0,0),A.halfHeight.set(0,w.height*.5,0),A.halfWidth.applyMatrix4(s),A.halfHeight.applyMatrix4(s),_++}else if(w.isPointLight){let A=i.point[h];A.position.setFromMatrixPosition(w.matrixWorld),A.position.applyMatrix4(m),h++}else if(w.isHemisphereLight){let A=i.hemi[p];A.direction.setFromMatrixPosition(w.matrixWorld),A.direction.transformDirection(m),p++}}}return{setup:a,setupView:c,state:i}}function Yw(n){let e=new tU(n),t=[],i=[],r=[];function o(d){u.camera=d,t.length=0,i.length=0,r.length=0}function s(d){d.isLightProbeGrid?r.push(d):t.push(d)}function a(d){i.push(d)}function c(){e.setup(t),r.sort((d,f)=>d.priority-f.priority||d.id-f.id)}function l(d){e.setupView(t,d)}let u={lightsArray:t,shadowsArray:i,lightProbeGridArray:r,camera:null,lights:e,transmissionRenderTarget:{},textureUnits:0};return{init:o,state:u,setupLights:c,setupLightsView:l,pushLight:s,pushShadow:a}}function nU(n){let e=new WeakMap;function t(r,o=0){let s=e.get(r),a;return s===void 0?(a=new Yw(n),e.set(r,[a])):o>=s.length?(a=new Yw(n),s.push(a)):a=s[o],a}function i(){e=new WeakMap}return{get:t,dispose:i}}var iU=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,rU=`uniform sampler2D shadow_pass;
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
}`,oU=[new F(1,0,0),new F(-1,0,0),new F(0,1,0),new F(0,-1,0),new F(0,0,1),new F(0,0,-1)],sU=[new F(0,-1,0),new F(0,-1,0),new F(0,0,1),new F(0,0,-1),new F(0,-1,0),new F(0,-1,0)],Xw=new wt,jl=new F,h0=new F;function aU(n,e,t){let i=new lo,r=new et,o=new et,s=new Lt,a=new fh,c=new hh,l={},u=t.maxTextureSize,d={[go]:xn,[xn]:go,[si]:si},f=new or({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new et},radius:{value:4}},vertexShader:iU,fragmentShader:rU}),h=f.clone();h.defines.HORIZONTAL_PASS=1;let g=new kn;g.setAttribute("position",new ti(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let _=new lt(g,f),p=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=ls;let m=this.type;this.render=function(C,y,E){if(p.enabled===!1||p.autoUpdate===!1&&p.needsUpdate===!1||C.length===0)return;this.type===zb&&(ke("WebGLShadowMap: PCFSoftShadowMap has been removed. Using PCFShadowMap instead."),this.type=ls);let k=n.getRenderTarget(),P=n.getActiveCubeFace(),L=n.getActiveMipmapLevel(),U=n.state;U.setBlending(us),U.buffers.depth.getReversed()===!0?U.buffers.color.setClear(0,0,0,0):U.buffers.color.setClear(1,1,1,1),U.buffers.depth.setTest(!0),U.setScissorTest(!1);let $=m!==this.type;$&&y.traverse(function(N){N.material&&(Array.isArray(N.material)?N.material.forEach(j=>j.needsUpdate=!0):N.material.needsUpdate=!0)});for(let N=0,j=C.length;N<j;N++){let Z=C[N],G=Z.shadow;if(G===void 0){ke("WebGLShadowMap:",Z,"has no shadow.");continue}if(G.autoUpdate===!1&&G.needsUpdate===!1)continue;r.copy(G.mapSize);let se=G.getFrameExtents();r.multiply(se),o.copy(G.mapSize),(r.x>u||r.y>u)&&(r.x>u&&(o.x=Math.floor(u/se.x),r.x=o.x*se.x,G.mapSize.x=o.x),r.y>u&&(o.y=Math.floor(u/se.y),r.y=o.y*se.y,G.mapSize.y=o.y));let q=n.state.buffers.depth.getReversed();if(G.camera._reversedDepth=q,G.map===null||$===!0){if(G.map!==null&&(G.map.depthTexture!==null&&(G.map.depthTexture.dispose(),G.map.depthTexture=null),G.map.dispose()),this.type===Va){if(Z.isPointLight){ke("WebGLShadowMap: VSM shadow maps are not supported for PointLights. Use PCF or BasicShadowMap instead.");continue}G.map=new ni(r.x,r.y,{format:yo,type:zi,minFilter:Fn,magFilter:Fn,generateMipmaps:!1}),G.map.texture.name=Z.name+".shadowMap",G.map.depthTexture=new Pr(r.x,r.y,xi),G.map.depthTexture.name=Z.name+".shadowMapDepth",G.map.depthTexture.format=Dr,G.map.depthTexture.compareFunction=null,G.map.depthTexture.minFilter=cn,G.map.depthTexture.magFilter=cn}else Z.isPointLight?(G.map=new $l(r.x),G.map.depthTexture=new wl(r.x,Vi)):(G.map=new ni(r.x,r.y),G.map.depthTexture=new Pr(r.x,r.y,Vi)),G.map.depthTexture.name=Z.name+".shadowMap",G.map.depthTexture.format=Dr,this.type===ls?(G.map.depthTexture.compareFunction=q?e0:Qv,G.map.depthTexture.minFilter=Fn,G.map.depthTexture.magFilter=Fn):(G.map.depthTexture.compareFunction=null,G.map.depthTexture.minFilter=cn,G.map.depthTexture.magFilter=cn);G.camera.updateProjectionMatrix()}G.map.isWebGLCubeRenderTarget!==!0&&(G.map.width!==r.x||G.map.height!==r.y)&&G.map.setSize(r.x,r.y);let T=G.map.isWebGLCubeRenderTarget?6:G.getViewportCount();Z.isPointLight!==!0&&G.updateMatrices(Z,E);let b=(G.camera.layers.mask&4294967294)!==0?G.camera.layers:E.layers;for(let ee=0;ee<T;ee++){let le=G.getCamera(ee);if(Z.isPointLight){let H=G.camera,te=G.matrix,ie=Z.distance||H.far;ie!==H.far&&(H.far=ie,H.updateProjectionMatrix()),jl.setFromMatrixPosition(Z.matrixWorld),H.position.copy(jl),h0.copy(H.position),h0.add(oU[ee]),H.up.copy(sU[ee]),H.lookAt(h0),H.updateMatrixWorld(),te.makeTranslation(-jl.x,-jl.y,-jl.z),Xw.multiplyMatrices(H.projectionMatrix,H.matrixWorldInverse),G._frustum.setFromProjectionMatrix(Xw,H.coordinateSystem,H.reversedDepth)}if(G.map.isWebGLCubeRenderTarget)n.setRenderTarget(G.map,ee),n.clear();else{ee===0&&(n.setRenderTarget(G.map),n.clear());let H=G.getViewport(ee);s.set(o.x*H.x,o.y*H.y,o.x*H.z,o.y*H.w),U.viewport(s)}i=G.getFrustum(ee),w(y,E,le,Z,b,this.type)}G.isPointLightShadow!==!0&&this.type===Va&&S(G,E),G.needsUpdate=!1}m=this.type,p.needsUpdate=!1,n.setRenderTarget(k,P,L)};function S(C,y){let E=e.update(_);f.defines.VSM_SAMPLES!==C.blurSamples&&(f.defines.VSM_SAMPLES=C.blurSamples,h.defines.VSM_SAMPLES=C.blurSamples,f.needsUpdate=!0,h.needsUpdate=!0),C.mapPass===null?C.mapPass=new ni(r.x,r.y,{format:yo,type:zi}):(C.mapPass.width!==C.map.width||C.mapPass.height!==C.map.height)&&C.mapPass.setSize(C.map.width,C.map.height),f.uniforms.shadow_pass.value=C.map.depthTexture,f.uniforms.resolution.value.set(C.map.width,C.map.height),f.uniforms.radius.value=C.radius,n.setRenderTarget(C.mapPass),n.clear(),n.renderBufferDirect(y,null,E,f,_,null),h.uniforms.shadow_pass.value=C.mapPass.texture,h.uniforms.resolution.value.set(C.map.width,C.map.height),h.uniforms.radius.value=C.radius,n.setRenderTarget(C.map),n.clear(),n.renderBufferDirect(y,null,E,h,_,null)}function I(C,y,E,k){let P=null,L=E.isPointLight===!0?C.customDistanceMaterial:C.customDepthMaterial;if(L!==void 0)P=L;else if(P=E.isPointLight===!0?c:a,n.localClippingEnabled&&y.clipShadows===!0&&Array.isArray(y.clippingPlanes)&&y.clippingPlanes.length!==0||y.displacementMap&&y.displacementScale!==0||y.alphaMap&&y.alphaTest>0||y.map&&y.alphaTest>0||y.alphaToCoverage===!0){let U=P.uuid,$=y.uuid,N=l[U];N===void 0&&(N={},l[U]=N);let j=N[$];j===void 0&&(j=P.clone(),N[$]=j,y.addEventListener("dispose",A)),P=j}if(P.visible=y.visible,P.wireframe=y.wireframe,k===Va?P.side=y.shadowSide!==null?y.shadowSide:y.side:P.side=y.shadowSide!==null?y.shadowSide:d[y.side],P.alphaMap=y.alphaMap,P.alphaTest=y.alphaToCoverage===!0?.5:y.alphaTest,P.map=y.map,P.clipShadows=y.clipShadows,P.clippingPlanes=y.clippingPlanes,P.clipIntersection=y.clipIntersection,P.displacementMap=y.displacementMap,P.displacementScale=y.displacementScale,P.displacementBias=y.displacementBias,P.wireframeLinewidth=y.wireframeLinewidth,P.linewidth=y.linewidth,E.isPointLight===!0&&P.isMeshDistanceMaterial===!0){let U=n.properties.get(P);U.light=E}return P}function w(C,y,E,k,P,L){if(C.visible===!1)return;if(C.layers.test(P)&&(C.isMesh||C.isLine||C.isPoints)&&(C.castShadow||C.receiveShadow&&L===Va)&&(!C.frustumCulled||C.intersectsFrustum(i))){C.modelViewMatrix.multiplyMatrices(E.matrixWorldInverse,C.matrixWorld);let N=e.update(C),j=C.material;if(Array.isArray(j)){let Z=N.groups;for(let G=0,se=Z.length;G<se;G++){let q=Z[G],T=j[q.materialIndex];if(T&&T.visible){let b=I(C,T,k,L);C.onBeforeShadow(n,C,y,E,N,b,q),n.renderBufferDirect(E,null,N,b,C,q),C.onAfterShadow(n,C,y,E,N,b,q)}}}else if(j.visible){let Z=I(C,j,k,L);C.onBeforeShadow(n,C,y,E,N,Z,null),n.renderBufferDirect(E,null,N,Z,C,null),C.onAfterShadow(n,C,y,E,N,Z,null)}}let $=C.children;for(let N=0,j=$.length;N<j;N++)w($[N],y,E,k,P,L)}function A(C){C.target.removeEventListener("dispose",A);for(let E in l){let k=l[E],P=C.target.uuid;P in k&&(k[P].dispose(),delete k[P])}}}function cU(n,e){function t(){let R=!1,J=new Lt,Y=null,me=new Lt(0,0,0,0);return{setMask:function(ue){Y!==ue&&!R&&(n.colorMask(ue,ue,ue,ue),Y=ue)},setLocked:function(ue){R=ue},setClear:function(ue,fe,De,Ze,ce){ce===!0&&(ue*=Ze,fe*=Ze,De*=Ze),J.set(ue,fe,De,Ze),me.equals(J)===!1&&(n.clearColor(ue,fe,De,Ze),me.copy(J))},reset:function(){R=!1,Y=null,me.set(-1,0,0,0)}}}function i(){let R=!1,J=!1,Y=null,me=null,ue=null;return{setReversed:function(fe){if(J!==fe){let De=e.get("EXT_clip_control");fe?De.clipControlEXT(De.LOWER_LEFT_EXT,De.ZERO_TO_ONE_EXT):De.clipControlEXT(De.LOWER_LEFT_EXT,De.NEGATIVE_ONE_TO_ONE_EXT),J=fe;let Ze=ue;ue=null,this.setClear(Ze)}},getReversed:function(){return J},setTest:function(fe){fe?ne(n.DEPTH_TEST):be(n.DEPTH_TEST)},setMask:function(fe){Y!==fe&&!R&&(n.depthMask(fe),Y=fe)},setFunc:function(fe){if(J&&(fe=Ew[fe]),me!==fe){switch(fe){case Jf:n.depthFunc(n.NEVER);break;case Qf:n.depthFunc(n.ALWAYS);break;case eh:n.depthFunc(n.LESS);break;case Ca:n.depthFunc(n.LEQUAL);break;case th:n.depthFunc(n.EQUAL);break;case nh:n.depthFunc(n.GEQUAL);break;case ih:n.depthFunc(n.GREATER);break;case rh:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}me=fe}},setLocked:function(fe){R=fe},setClear:function(fe){ue!==fe&&(ue=fe,J&&(fe=1-fe),n.clearDepth(fe))},reset:function(){R=!1,Y=null,me=null,ue=null,J=!1}}}function r(){let R=!1,J=null,Y=null,me=null,ue=null,fe=null,De=null,Ze=null,ce=null;return{setTest:function(Oe){R||(Oe?ne(n.STENCIL_TEST):be(n.STENCIL_TEST))},setMask:function(Oe){J!==Oe&&!R&&(n.stencilMask(Oe),J=Oe)},setFunc:function(Oe,Xe,Se){(Y!==Oe||me!==Xe||ue!==Se)&&(n.stencilFunc(Oe,Xe,Se),Y=Oe,me=Xe,ue=Se)},setOp:function(Oe,Xe,Se){(fe!==Oe||De!==Xe||Ze!==Se)&&(n.stencilOp(Oe,Xe,Se),fe=Oe,De=Xe,Ze=Se)},setLocked:function(Oe){R=Oe},setClear:function(Oe){ce!==Oe&&(n.clearStencil(Oe),ce=Oe)},reset:function(){R=!1,J=null,Y=null,me=null,ue=null,fe=null,De=null,Ze=null,ce=null}}}let o=new t,s=new i,a=new r,c={},l=new WeakMap,u={},d={},f={},h=new WeakMap,g=[],_=null,p=!1,m=null,S=null,I=null,w=null,A=null,C=null,y=null,E=new Ye(0,0,0),k=0,P=!1,L=null,U=null,$=null,N=null,j=null,Z=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),G=!1,se=0,q=n.getParameter(n.VERSION);q.indexOf("WebGL")!==-1?(se=parseFloat(/^WebGL (\d)/.exec(q)[1]),G=se>=1):q.indexOf("OpenGL ES")!==-1&&(se=parseFloat(/^OpenGL ES (\d)/.exec(q)[1]),G=se>=2);let T=null,b={},ee=n.getParameter(n.SCISSOR_BOX),le=n.getParameter(n.VIEWPORT),H=new Lt().fromArray(ee),te=new Lt().fromArray(le);function ie(R,J,Y,me){let ue=new Uint8Array(4),fe=n.createTexture();n.bindTexture(R,fe),n.texParameteri(R,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(R,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let De=0;De<Y;De++)R===n.TEXTURE_3D||R===n.TEXTURE_2D_ARRAY?n.texImage3D(J,0,n.RGBA,1,1,me,0,n.RGBA,n.UNSIGNED_BYTE,ue):n.texImage2D(J+De,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,ue);return fe}let re={};re[n.TEXTURE_2D]=ie(n.TEXTURE_2D,n.TEXTURE_2D,1),re[n.TEXTURE_CUBE_MAP]=ie(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),re[n.TEXTURE_2D_ARRAY]=ie(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),re[n.TEXTURE_3D]=ie(n.TEXTURE_3D,n.TEXTURE_3D,1,1),o.setClear(0,0,0,1),s.setClear(1),a.setClear(0),ne(n.DEPTH_TEST),s.setFunc(Ca),It(!1),ut(Ov),ne(n.CULL_FACE),ft(us);function ne(R){u[R]!==!0&&(n.enable(R),u[R]=!0)}function be(R){u[R]!==!1&&(n.disable(R),u[R]=!1)}function $e(R,J){return f[R]!==J?(n.bindFramebuffer(R,J),f[R]=J,R===n.DRAW_FRAMEBUFFER&&(f[n.FRAMEBUFFER]=J),R===n.FRAMEBUFFER&&(f[n.DRAW_FRAMEBUFFER]=J),!0):!1}function xe(R,J){let Y=g,me=!1;if(R){Y=h.get(J),Y===void 0&&(Y=[],h.set(J,Y));let ue=R.textures;if(Y.length!==ue.length||Y[0]!==n.COLOR_ATTACHMENT0){for(let fe=0,De=ue.length;fe<De;fe++)Y[fe]=n.COLOR_ATTACHMENT0+fe;Y.length=ue.length,me=!0}}else Y[0]!==n.BACK&&(Y[0]=n.BACK,me=!0);me&&n.drawBuffers(Y)}function Le(R){return _!==R?(n.useProgram(R),_=R,!0):!1}let ze={[ds]:n.FUNC_ADD,[jb]:n.FUNC_SUBTRACT,[Wb]:n.FUNC_REVERSE_SUBTRACT};ze[$b]=n.MIN,ze[qb]=n.MAX;let we={[Yb]:n.ZERO,[Xb]:n.ONE,[Zb]:n.SRC_COLOR,[Uv]:n.SRC_ALPHA,[nw]:n.SRC_ALPHA_SATURATE,[ew]:n.DST_COLOR,[Jb]:n.DST_ALPHA,[Kb]:n.ONE_MINUS_SRC_COLOR,[Bv]:n.ONE_MINUS_SRC_ALPHA,[tw]:n.ONE_MINUS_DST_COLOR,[Qb]:n.ONE_MINUS_DST_ALPHA,[iw]:n.CONSTANT_COLOR,[rw]:n.ONE_MINUS_CONSTANT_COLOR,[ow]:n.CONSTANT_ALPHA,[sw]:n.ONE_MINUS_CONSTANT_ALPHA};function ft(R,J,Y,me,ue,fe,De,Ze,ce,Oe){if(R===us){p===!0&&(be(n.BLEND),p=!1);return}if(p===!1&&(ne(n.BLEND),p=!0),R!==Gb){if(R!==m||Oe!==P){if((S!==ds||A!==ds)&&(n.blendEquation(n.FUNC_ADD),S=ds,A=ds),Oe)switch(R){case za:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Lv:n.blendFunc(n.ONE,n.ONE);break;case Fv:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case kv:n.blendFuncSeparate(n.DST_COLOR,n.ONE_MINUS_SRC_ALPHA,n.ZERO,n.ONE);break;default:He("WebGLState: Invalid blending: ",R);break}else switch(R){case za:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case Lv:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE,n.ONE,n.ONE);break;case Fv:He("WebGLState: SubtractiveBlending requires material.premultipliedAlpha = true");break;case kv:He("WebGLState: MultiplyBlending requires material.premultipliedAlpha = true");break;default:He("WebGLState: Invalid blending: ",R);break}I=null,w=null,C=null,y=null,E.set(0,0,0),k=0,m=R,P=Oe}return}ue=ue||J,fe=fe||Y,De=De||me,(J!==S||ue!==A)&&(n.blendEquationSeparate(ze[J],ze[ue]),S=J,A=ue),(Y!==I||me!==w||fe!==C||De!==y)&&(n.blendFuncSeparate(we[Y],we[me],we[fe],we[De]),I=Y,w=me,C=fe,y=De),(Ze.equals(E)===!1||ce!==k)&&(n.blendColor(Ze.r,Ze.g,Ze.b,ce),E.copy(Ze),k=ce),m=R,P=!1}function ht(R,J){R.side===si?be(n.CULL_FACE):ne(n.CULL_FACE);let Y=R.side===xn;J&&(Y=!Y),It(Y),R.blending===za&&R.transparent===!1?ft(us):ft(R.blending,R.blendEquation,R.blendSrc,R.blendDst,R.blendEquationAlpha,R.blendSrcAlpha,R.blendDstAlpha,R.blendColor,R.blendAlpha,R.premultipliedAlpha),s.setFunc(R.depthFunc),s.setTest(R.depthTest),s.setMask(R.depthWrite),o.setMask(R.colorWrite);let me=R.stencilWrite;a.setTest(me),me&&(a.setMask(R.stencilWriteMask),a.setFunc(R.stencilFunc,R.stencilRef,R.stencilFuncMask),a.setOp(R.stencilFail,R.stencilZFail,R.stencilZPass)),St(R.polygonOffset,R.polygonOffsetFactor,R.polygonOffsetUnits),R.alphaToCoverage===!0?ne(n.SAMPLE_ALPHA_TO_COVERAGE):be(n.SAMPLE_ALPHA_TO_COVERAGE)}function It(R){L!==R&&(R?n.frontFace(n.CW):n.frontFace(n.CCW),L=R)}function ut(R){R!==Hb?(ne(n.CULL_FACE),R!==U&&(R===Ov?n.cullFace(n.BACK):R===Vb?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):be(n.CULL_FACE),U=R}function en(R){R!==$&&(G&&n.lineWidth(R),$=R)}function St(R,J,Y){R?(ne(n.POLYGON_OFFSET_FILL),(N!==J||j!==Y)&&(N=J,j=Y,s.getReversed()&&(J=-J,Y=-Y),n.polygonOffset(J,Y))):be(n.POLYGON_OFFSET_FILL)}function Un(R){R?ne(n.SCISSOR_TEST):be(n.SCISSOR_TEST)}function Bn(R){R===void 0&&(R=n.TEXTURE0+Z-1),T!==R&&(n.activeTexture(R),T=R)}function Hn(R,J,Y){Y===void 0&&(T===null?Y=n.TEXTURE0+Z-1:Y=T);let me=b[Y];me===void 0&&(me={type:void 0,texture:void 0},b[Y]=me),(me.type!==R||me.texture!==J)&&(T!==Y&&(n.activeTexture(Y),T=Y),n.bindTexture(R,J||re[R]),me.type=R,me.texture=J)}function O(){let R=b[T];R!==void 0&&R.type!==void 0&&(n.bindTexture(R.type,null),R.type=void 0,R.texture=void 0)}function Vn(){try{n.compressedTexImage2D(...arguments)}catch(R){He("WebGLState:",R)}}function Tt(){try{n.compressedTexImage3D(...arguments)}catch(R){He("WebGLState:",R)}}function At(){try{n.texSubImage2D(...arguments)}catch(R){He("WebGLState:",R)}}function _e(){try{n.texSubImage3D(...arguments)}catch(R){He("WebGLState:",R)}}function Ut(){try{n.compressedTexSubImage2D(...arguments)}catch(R){He("WebGLState:",R)}}function Pe(){try{n.compressedTexSubImage3D(...arguments)}catch(R){He("WebGLState:",R)}}function Ue(){try{n.texStorage2D(...arguments)}catch(R){He("WebGLState:",R)}}function M(){try{n.texStorage3D(...arguments)}catch(R){He("WebGLState:",R)}}function v(){try{n.texImage2D(...arguments)}catch(R){He("WebGLState:",R)}}function V(){try{n.texImage3D(...arguments)}catch(R){He("WebGLState:",R)}}function ae(R){return d[R]!==void 0?d[R]:n.getParameter(R)}function Q(R,J){d[R]!==J&&(n.pixelStorei(R,J),d[R]=J)}function de(R){H.equals(R)===!1&&(n.scissor(R.x,R.y,R.z,R.w),H.copy(R))}function ye(R){te.equals(R)===!1&&(n.viewport(R.x,R.y,R.z,R.w),te.copy(R))}function X(R,J){let Y=l.get(J);Y===void 0&&(Y=new WeakMap,l.set(J,Y));let me=Y.get(R);me===void 0&&(me=n.getUniformBlockIndex(J,R.name),n.uniformBlockBinding(J,me,me),Y.set(R,me))}function K(R,J,Y){let ue=l.get(J).get(R);c[ue]!==Y&&(n.bindBufferBase(n.UNIFORM_BUFFER,ue,Y),c[ue]=Y)}function pe(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),s.setReversed(!1),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),n.pixelStorei(n.PACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,!1),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,!1),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,n.BROWSER_DEFAULT_WEBGL),n.pixelStorei(n.PACK_ROW_LENGTH,0),n.pixelStorei(n.PACK_SKIP_PIXELS,0),n.pixelStorei(n.PACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_ROW_LENGTH,0),n.pixelStorei(n.UNPACK_IMAGE_HEIGHT,0),n.pixelStorei(n.UNPACK_SKIP_PIXELS,0),n.pixelStorei(n.UNPACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_SKIP_IMAGES,0),u={},d={},T=null,b={},f={},c={},h=new WeakMap,g=[],_=null,p=!1,m=null,S=null,I=null,w=null,A=null,C=null,y=null,E=new Ye(0,0,0),k=0,P=!1,L=null,U=null,$=null,N=null,j=null,H.set(0,0,n.canvas.width,n.canvas.height),te.set(0,0,n.canvas.width,n.canvas.height),o.reset(),s.reset(),a.reset()}return{buffers:{color:o,depth:s,stencil:a},enable:ne,disable:be,bindFramebuffer:$e,drawBuffers:xe,useProgram:Le,setBlending:ft,setMaterial:ht,setFlipSided:It,setCullFace:ut,setLineWidth:en,setPolygonOffset:St,setScissorTest:Un,activeTexture:Bn,bindTexture:Hn,unbindTexture:O,compressedTexImage2D:Vn,compressedTexImage3D:Tt,texImage2D:v,texImage3D:V,pixelStorei:Q,getParameter:ae,updateUBOMapping:X,uniformBlockBinding:K,texStorage2D:Ue,texStorage3D:M,texSubImage2D:At,texSubImage3D:_e,compressedTexSubImage2D:Ut,compressedTexSubImage3D:Pe,scissor:de,viewport:ye,reset:pe}}function lU(n,e,t,i,r,o,s){let a=e.has("WEBGL_multisampled_render_to_texture")?e.get("WEBGL_multisampled_render_to_texture"):null,c=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),l=new et,u=new WeakMap,d=new Set,f,h=new WeakMap,g=new Set,_=new FinalizationRegistry(M=>g.delete(M)),p=!1;try{p=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function m(M,v){return p?new OffscreenCanvas(M,v):Ra("canvas")}function S(M,v,V){let ae=1,Q=Ue(M);if((Q.width>V||Q.height>V)&&(ae=V/Math.max(Q.width,Q.height)),ae<1)if(typeof HTMLImageElement<"u"&&M instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&M instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&M instanceof ImageBitmap||typeof VideoFrame<"u"&&M instanceof VideoFrame){let de=Math.floor(ae*Q.width),ye=Math.floor(ae*Q.height);f===void 0&&(f=m(de,ye));let X=v?m(de,ye):f;return X.width=de,X.height=ye,X.getContext("2d").drawImage(M,0,0,de,ye),ke("WebGLRenderer: Texture has been resized from ("+Q.width+"x"+Q.height+") to ("+de+"x"+ye+")."),X}else return"data"in M&&ke("WebGLRenderer: Image in DataTexture is too big ("+Q.width+"x"+Q.height+")."),M;return M}function I(M){return M.generateMipmaps}function w(M){n.generateMipmap(M)}function A(M){return M.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:M.isWebGL3DRenderTarget?n.TEXTURE_3D:M.isWebGLArrayRenderTarget||M.isCompressedArrayTexture?n.TEXTURE_2D_ARRAY:n.TEXTURE_2D}function C(M,v,V,ae,Q,de=!1){if(M!==null){if(n[M]!==void 0)return n[M];ke("WebGLRenderer: Attempt to use non-existing WebGL internal format '"+M+"'")}let ye;ae&&(ye=e.get("EXT_texture_norm16"),ye||ke("WebGLRenderer: Unable to use normalized textures without EXT_texture_norm16 extension"));let X=v;if(v===n.RED&&(V===n.FLOAT&&(X=n.R32F),V===n.HALF_FLOAT&&(X=n.R16F),V===n.UNSIGNED_BYTE&&(X=n.R8),V===n.UNSIGNED_SHORT&&ye&&(X=ye.R16_EXT),V===n.SHORT&&ye&&(X=ye.R16_SNORM_EXT)),v===n.RED_INTEGER&&(V===n.UNSIGNED_BYTE&&(X=n.R8UI),V===n.UNSIGNED_SHORT&&(X=n.R16UI),V===n.UNSIGNED_INT&&(X=n.R32UI),V===n.BYTE&&(X=n.R8I),V===n.SHORT&&(X=n.R16I),V===n.INT&&(X=n.R32I)),v===n.RG&&(V===n.FLOAT&&(X=n.RG32F),V===n.HALF_FLOAT&&(X=n.RG16F),V===n.UNSIGNED_BYTE&&(X=n.RG8),V===n.UNSIGNED_SHORT&&ye&&(X=ye.RG16_EXT),V===n.SHORT&&ye&&(X=ye.RG16_SNORM_EXT)),v===n.RG_INTEGER&&(V===n.UNSIGNED_BYTE&&(X=n.RG8UI),V===n.UNSIGNED_SHORT&&(X=n.RG16UI),V===n.UNSIGNED_INT&&(X=n.RG32UI),V===n.BYTE&&(X=n.RG8I),V===n.SHORT&&(X=n.RG16I),V===n.INT&&(X=n.RG32I)),v===n.RGB_INTEGER&&(V===n.UNSIGNED_BYTE&&(X=n.RGB8UI),V===n.UNSIGNED_SHORT&&(X=n.RGB16UI),V===n.UNSIGNED_INT&&(X=n.RGB32UI),V===n.BYTE&&(X=n.RGB8I),V===n.SHORT&&(X=n.RGB16I),V===n.INT&&(X=n.RGB32I)),v===n.RGBA_INTEGER&&(V===n.UNSIGNED_BYTE&&(X=n.RGBA8UI),V===n.UNSIGNED_SHORT&&(X=n.RGBA16UI),V===n.UNSIGNED_INT&&(X=n.RGBA32UI),V===n.BYTE&&(X=n.RGBA8I),V===n.SHORT&&(X=n.RGBA16I),V===n.INT&&(X=n.RGBA32I)),v===n.RGB&&(V===n.UNSIGNED_SHORT&&ye&&(X=ye.RGB16_EXT),V===n.SHORT&&ye&&(X=ye.RGB16_SNORM_EXT),V===n.UNSIGNED_INT_5_9_9_9_REV&&(X=n.RGB9_E5),V===n.UNSIGNED_INT_10F_11F_11F_REV&&(X=n.R11F_G11F_B10F)),v===n.RGBA){let K=de?pl:st.getTransfer(Q);V===n.FLOAT&&(X=n.RGBA32F),V===n.HALF_FLOAT&&(X=n.RGBA16F),V===n.UNSIGNED_BYTE&&(X=K===xt?n.SRGB8_ALPHA8:n.RGBA8),V===n.UNSIGNED_SHORT&&ye&&(X=ye.RGBA16_EXT),V===n.SHORT&&ye&&(X=ye.RGBA16_SNORM_EXT),V===n.UNSIGNED_SHORT_4_4_4_4&&(X=n.RGBA4),V===n.UNSIGNED_SHORT_5_5_5_1&&(X=n.RGB5_A1)}return(X===n.R16F||X===n.R32F||X===n.RG16F||X===n.RG32F||X===n.RGBA16F||X===n.RGBA32F)&&e.get("EXT_color_buffer_float"),X}function y(M,v){let V;return M?v===null||v===Vi||v===hs?V=n.DEPTH24_STENCIL8:v===xi?V=n.DEPTH32F_STENCIL8:v===ja&&(V=n.DEPTH24_STENCIL8,ke("DepthTexture: 16 bit depth attachment is not supported with stencil. Using 24-bit attachment.")):v===null||v===Vi||v===hs?V=n.DEPTH_COMPONENT24:v===xi?V=n.DEPTH_COMPONENT32F:v===ja&&(V=n.DEPTH_COMPONENT16),V}function E(M,v){return I(M)===!0||M.isFramebufferTexture&&M.minFilter!==cn&&M.minFilter!==Fn?Math.log2(Math.max(v.width,v.height))+1:M.mipmaps.length>0?M.mipmaps.length:M.isCompressedTexture&&Array.isArray(M.image)?v.mipmaps.length:1}function k(M){let v=new WeakRef(M);i.get(M).__ref=v,g.add(v),_.register(M,v,v)}function P(M){let v=i.get(M).__ref;v!==void 0&&(g.delete(v),_.unregister(v))}function L(M){$(M.target)}function U(M){N(M.target)}function $(M){M.removeEventListener("dispose",L),P(M),Z(M),M.isVideoTexture&&u.delete(M),M.isHTMLTexture&&d.delete(M)}function N(M){M.removeEventListener("dispose",U),P(M),se(M)}function j(){for(let M of g){let v=M.deref();v!==void 0&&(v.isRenderTarget===!0?N(v):$(v))}g.clear(),d.clear()}function Z(M){let v=i.get(M);if(v.__webglInit===void 0)return;let V=M.source,ae=h.get(V);if(ae){let Q=ae[v.__cacheKey];Q.usedTimes--,Q.usedTimes===0&&G(M),Object.keys(ae).length===0&&h.delete(V)}i.remove(M)}function G(M){let v=i.get(M);n.deleteTexture(v.__webglTexture);let V=M.source,ae=h.get(V);delete ae[v.__cacheKey],s.memory.textures--}function se(M){let v=i.get(M);v.__depthDisposeCallback&&v.__depthDisposeCallback();let V=M.depthTexture;if(V&&V.renderTarget===M&&$(V),M.isWebGLCubeRenderTarget)for(let Q=0;Q<6;Q++){if(Array.isArray(v.__webglFramebuffer[Q]))for(let de=0;de<v.__webglFramebuffer[Q].length;de++)n.deleteFramebuffer(v.__webglFramebuffer[Q][de]);else n.deleteFramebuffer(v.__webglFramebuffer[Q]);v.__webglDepthbuffer&&n.deleteRenderbuffer(v.__webglDepthbuffer[Q])}else{if(Array.isArray(v.__webglFramebuffer))for(let Q=0;Q<v.__webglFramebuffer.length;Q++)n.deleteFramebuffer(v.__webglFramebuffer[Q]);else n.deleteFramebuffer(v.__webglFramebuffer);if(v.__webglDepthbuffer&&n.deleteRenderbuffer(v.__webglDepthbuffer),v.__webglMultisampledFramebuffer&&n.deleteFramebuffer(v.__webglMultisampledFramebuffer),v.__webglColorRenderbuffer)for(let Q=0;Q<v.__webglColorRenderbuffer.length;Q++)v.__webglColorRenderbuffer[Q]&&n.deleteRenderbuffer(v.__webglColorRenderbuffer[Q]);v.__webglDepthRenderbuffer&&n.deleteRenderbuffer(v.__webglDepthRenderbuffer)}let ae=M.textures;for(let Q=0,de=ae.length;Q<de;Q++){let ye=i.get(ae[Q]);ye.__webglTexture&&(n.deleteTexture(ye.__webglTexture),s.memory.textures--),i.remove(ae[Q])}i.remove(M)}let q=0;function T(){q=0}function b(){return q}function ee(M){q=M}function le(){let M=q;return M>=r.maxTextures&&ke("WebGLTextures: Trying to use "+(M+1)+" texture units while this GPU supports only "+r.maxTextures),q+=1,M}function H(M){let v=[];return v.push(M.wrapS),v.push(M.wrapT),v.push(M.wrapR||0),v.push(M.magFilter),v.push(M.minFilter),v.push(M.anisotropy),v.push(M.internalFormat),v.push(M.format),v.push(M.type),v.push(M.generateMipmaps),v.push(M.mipmapsAutoUpdate),v.push(M.premultiplyAlpha),v.push(M.flipY),v.push(M.unpackAlignment),v.push(M.colorSpace),v.join()}function te(M,v){let V=i.get(M);if(M.isVideoTexture&&Ut(M),M.isRenderTargetTexture===!1&&M.isExternalTexture!==!0&&M.version>0&&V.__version!==M.version){let ae=M.image;if(ae===null)ke("WebGLRenderer: Texture marked for update but no image data found.");else if(ae.complete===!1)ke("WebGLRenderer: Texture marked for update but image is incomplete");else{ht(V,M,v);return}}else M.isExternalTexture&&(V.__webglTexture=M.sourceTexture?M.sourceTexture:null);t.bindTexture(n.TEXTURE_2D,V.__webglTexture,n.TEXTURE0+v)}function ie(M,v){let V=i.get(M);if(M.isRenderTargetTexture===!1&&M.version>0&&V.__version!==M.version){ht(V,M,v);return}else M.isExternalTexture&&(V.__webglTexture=M.sourceTexture?M.sourceTexture:null);t.bindTexture(n.TEXTURE_2D_ARRAY,V.__webglTexture,n.TEXTURE0+v)}function re(M,v){let V=i.get(M);if(M.isRenderTargetTexture===!1&&M.version>0&&V.__version!==M.version){ht(V,M,v);return}t.bindTexture(n.TEXTURE_3D,V.__webglTexture,n.TEXTURE0+v)}function ne(M,v){let V=i.get(M);if(M.version>0&&V.__version!==M.version){It(V,M,v);return}t.bindTexture(n.TEXTURE_CUBE_MAP,V.__webglTexture,n.TEXTURE0+v)}let be={[Ia]:n.REPEAT,[nr]:n.CLAMP_TO_EDGE,[oh]:n.MIRRORED_REPEAT},$e={[cn]:n.NEAREST,[lw]:n.NEAREST_MIPMAP_NEAREST,[Fl]:n.NEAREST_MIPMAP_LINEAR,[Fn]:n.LINEAR,[Ih]:n.LINEAR_MIPMAP_NEAREST,[Or]:n.LINEAR_MIPMAP_LINEAR},xe={[hw]:n.NEVER,[t0]:n.ALWAYS,[pw]:n.LESS,[Qv]:n.LEQUAL,[mw]:n.EQUAL,[e0]:n.GEQUAL,[gw]:n.GREATER,[yw]:n.NOTEQUAL};function Le(M,v){if(v.type===xi&&e.has("OES_texture_float_linear")===!1&&(v.magFilter===Fn||v.magFilter===Ih||v.magFilter===Fl||v.magFilter===Or||v.minFilter===Fn||v.minFilter===Ih||v.minFilter===Fl||v.minFilter===Or)&&ke("WebGLRenderer: Unable to use linear filtering with floating point textures. OES_texture_float_linear not supported on this device."),n.texParameteri(M,n.TEXTURE_WRAP_S,be[v.wrapS]),n.texParameteri(M,n.TEXTURE_WRAP_T,be[v.wrapT]),(M===n.TEXTURE_3D||M===n.TEXTURE_2D_ARRAY)&&n.texParameteri(M,n.TEXTURE_WRAP_R,be[v.wrapR]),n.texParameteri(M,n.TEXTURE_MAG_FILTER,$e[v.magFilter]),n.texParameteri(M,n.TEXTURE_MIN_FILTER,$e[v.minFilter]),v.compareFunction&&(n.texParameteri(M,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(M,n.TEXTURE_COMPARE_FUNC,xe[v.compareFunction])),e.has("EXT_texture_filter_anisotropic")===!0){if(v.magFilter===cn||v.minFilter!==Fl&&v.minFilter!==Or||v.type===xi&&e.has("OES_texture_float_linear")===!1)return;if(v.anisotropy>1||i.get(v).__currentAnisotropy){let V=e.get("EXT_texture_filter_anisotropic");n.texParameterf(M,V.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(v.anisotropy,r.getMaxAnisotropy())),i.get(v).__currentAnisotropy=v.anisotropy}}}function ze(M,v){let V=!1;M.__webglInit===void 0&&(M.__webglInit=!0,v.addEventListener("dispose",L),k(v));let ae=v.source,Q=h.get(ae);Q===void 0&&(Q={},h.set(ae,Q));let de=H(v);if(de!==M.__cacheKey){Q[de]===void 0&&(Q[de]={texture:n.createTexture(),usedTimes:0},s.memory.textures++,V=!0),Q[de].usedTimes++;let ye=Q[M.__cacheKey];ye!==void 0&&(Q[M.__cacheKey].usedTimes--,ye.usedTimes===0&&G(v)),M.__cacheKey=de,M.__webglTexture=Q[de].texture}return V}function we(M,v,V){return Math.floor(Math.floor(M/V)/v)}function ft(M,v,V,ae){let de=M.updateRanges;if(de.length===0)t.texSubImage2D(n.TEXTURE_2D,0,0,0,v.width,v.height,V,ae,v.data);else{de.sort((R,J)=>R.start-J.start);let ye=0;for(let R=1;R<de.length;R++){let J=de[ye],Y=de[R],me=J.start+J.count,ue=we(Y.start,v.width,4),fe=we(J.start,v.width,4);Y.start<=me+1&&ue===fe&&we(Y.start+Y.count-1,v.width,4)===ue?J.count=Math.max(J.count,Y.start+Y.count-J.start):(++ye,de[ye]=Y)}de.length=ye+1;let X=t.getParameter(n.UNPACK_ROW_LENGTH),K=t.getParameter(n.UNPACK_SKIP_PIXELS),pe=t.getParameter(n.UNPACK_SKIP_ROWS);t.pixelStorei(n.UNPACK_ROW_LENGTH,v.width);for(let R=0,J=de.length;R<J;R++){let Y=de[R],me=Math.floor(Y.start/4),ue=Math.ceil(Y.count/4),fe=me%v.width,De=Math.floor(me/v.width),Ze=ue,ce=1;t.pixelStorei(n.UNPACK_SKIP_PIXELS,fe),t.pixelStorei(n.UNPACK_SKIP_ROWS,De),t.texSubImage2D(n.TEXTURE_2D,0,fe,De,Ze,ce,V,ae,v.data)}M.clearUpdateRanges(),t.pixelStorei(n.UNPACK_ROW_LENGTH,X),t.pixelStorei(n.UNPACK_SKIP_PIXELS,K),t.pixelStorei(n.UNPACK_SKIP_ROWS,pe)}}function ht(M,v,V){let ae=n.TEXTURE_2D;(v.isDataArrayTexture||v.isCompressedArrayTexture)&&(ae=n.TEXTURE_2D_ARRAY),v.isData3DTexture&&(ae=n.TEXTURE_3D);let Q=ze(M,v),de=v.source;t.bindTexture(ae,M.__webglTexture,n.TEXTURE0+V);let ye=i.get(de);if(de.version!==ye.__version||Q===!0){if(t.activeTexture(n.TEXTURE0+V),(typeof ImageBitmap<"u"&&v.image instanceof ImageBitmap)===!1){let ce=st.getPrimaries(st.workingColorSpace),Oe=v.colorSpace===Fr?null:st.getPrimaries(v.colorSpace),Xe=v.colorSpace===Fr||ce===Oe?n.NONE:n.BROWSER_DEFAULT_WEBGL;t.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,v.flipY),t.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,v.premultiplyAlpha),t.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,Xe)}t.pixelStorei(n.UNPACK_ALIGNMENT,v.unpackAlignment);let K=S(v.image,!1,r.maxTextureSize);K=Pe(v,K);let pe=o.convert(v.format,v.colorSpace),R=o.convert(v.type),J=C(v.internalFormat,pe,R,v.normalized,v.colorSpace,v.isVideoTexture);Le(ae,v);let Y,me=v.mipmaps,ue=v.isVideoTexture!==!0,fe=ye.__version===void 0||Q===!0,De=de.dataReady,Ze=E(v,K);if(v.isDepthTexture)J=y(v.format===Lr,v.type),fe&&(ue?t.texStorage2D(n.TEXTURE_2D,1,J,K.width,K.height):t.texImage2D(n.TEXTURE_2D,0,J,K.width,K.height,0,pe,R,null));else if(v.isDataTexture)if(me.length>0){ue&&fe&&t.texStorage2D(n.TEXTURE_2D,Ze,J,me[0].width,me[0].height);for(let ce=0,Oe=me.length;ce<Oe;ce++)Y=me[ce],ue?De&&t.texSubImage2D(n.TEXTURE_2D,ce,0,0,Y.width,Y.height,pe,R,Y.data):t.texImage2D(n.TEXTURE_2D,ce,J,Y.width,Y.height,0,pe,R,Y.data);v.generateMipmaps=!1}else ue?(fe&&t.texStorage2D(n.TEXTURE_2D,Ze,J,K.width,K.height),De&&ft(v,K,pe,R)):t.texImage2D(n.TEXTURE_2D,0,J,K.width,K.height,0,pe,R,K.data);else if(v.isCompressedTexture)if(v.isCompressedArrayTexture){ue&&fe&&t.texStorage3D(n.TEXTURE_2D_ARRAY,Ze,J,me[0].width,me[0].height,K.depth);for(let ce=0,Oe=me.length;ce<Oe;ce++)if(Y=me[ce],v.format!==Gi)if(pe!==null)if(ue){if(De)if(v.layerUpdates.size>0){let Xe=d0(Y.width,Y.height,v.format,v.type);for(let Se of v.layerUpdates){let Et=Y.data.subarray(Se*Xe/Y.data.BYTES_PER_ELEMENT,(Se+1)*Xe/Y.data.BYTES_PER_ELEMENT);t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,ce,0,0,Se,Y.width,Y.height,1,pe,Et)}}else t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,ce,0,0,0,Y.width,Y.height,K.depth,pe,Y.data)}else t.compressedTexImage3D(n.TEXTURE_2D_ARRAY,ce,J,Y.width,Y.height,K.depth,0,Y.data,0,0);else ke("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()");else ue?De&&t.texSubImage3D(n.TEXTURE_2D_ARRAY,ce,0,0,0,Y.width,Y.height,K.depth,pe,R,Y.data):t.texImage3D(n.TEXTURE_2D_ARRAY,ce,J,Y.width,Y.height,K.depth,0,pe,R,Y.data);v.layerUpdates.size>0&&v.clearLayerUpdates()}else{ue&&fe&&t.texStorage2D(n.TEXTURE_2D,Ze,J,me[0].width,me[0].height);for(let ce=0,Oe=me.length;ce<Oe;ce++)Y=me[ce],v.format!==Gi?pe!==null?ue?De&&t.compressedTexSubImage2D(n.TEXTURE_2D,ce,0,0,Y.width,Y.height,pe,Y.data):t.compressedTexImage2D(n.TEXTURE_2D,ce,J,Y.width,Y.height,0,Y.data):ke("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):ue?De&&t.texSubImage2D(n.TEXTURE_2D,ce,0,0,Y.width,Y.height,pe,R,Y.data):t.texImage2D(n.TEXTURE_2D,ce,J,Y.width,Y.height,0,pe,R,Y.data)}else if(v.isDataArrayTexture)if(ue){if(fe&&t.texStorage3D(n.TEXTURE_2D_ARRAY,Ze,J,K.width,K.height,K.depth),De)if(v.layerUpdates.size>0){let ce=d0(K.width,K.height,v.format,v.type);for(let Oe of v.layerUpdates){let Xe=K.data.subarray(Oe*ce/K.data.BYTES_PER_ELEMENT,(Oe+1)*ce/K.data.BYTES_PER_ELEMENT);t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,Oe,K.width,K.height,1,pe,R,Xe)}v.clearLayerUpdates()}else t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,K.width,K.height,K.depth,pe,R,K.data)}else t.texImage3D(n.TEXTURE_2D_ARRAY,0,J,K.width,K.height,K.depth,0,pe,R,K.data);else if(v.isData3DTexture)ue?(fe&&t.texStorage3D(n.TEXTURE_3D,Ze,J,K.width,K.height,K.depth),De&&t.texSubImage3D(n.TEXTURE_3D,0,0,0,0,K.width,K.height,K.depth,pe,R,K.data)):t.texImage3D(n.TEXTURE_3D,0,J,K.width,K.height,K.depth,0,pe,R,K.data);else if(v.isFramebufferTexture){if(fe)if(ue)t.texStorage2D(n.TEXTURE_2D,Ze,J,K.width,K.height);else{let ce=K.width,Oe=K.height;for(let Xe=0;Xe<Ze;Xe++)t.texImage2D(n.TEXTURE_2D,Xe,J,ce,Oe,0,pe,R,null),ce>>=1,Oe>>=1}}else if(v.isHTMLTexture){if("texElementImage2D"in n){let ce=n.canvas;if(ce.hasAttribute("layoutsubtree")||ce.setAttribute("layoutsubtree","true"),K.parentNode!==ce){ce.appendChild(K),d.add(v),ce.onpaint=Oe=>{let Xe=Oe.changedElements;for(let Se of d)Xe.includes(Se.image)&&(Se.needsUpdate=!0)},ce.requestPaint();return}if(n.texElementImage2D.length===3)n.texElementImage2D(n.TEXTURE_2D,n.RGBA8,K);else{let Xe=n.RGBA,Se=n.RGBA,Et=n.UNSIGNED_BYTE;n.texElementImage2D(n.TEXTURE_2D,0,Xe,Se,Et,K)}n.texParameteri(n.TEXTURE_2D,n.TEXTURE_MIN_FILTER,n.LINEAR),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_S,n.CLAMP_TO_EDGE),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_T,n.CLAMP_TO_EDGE)}}else if(me.length>0){if(ue&&fe){let ce=Ue(me[0]);t.texStorage2D(n.TEXTURE_2D,Ze,J,ce.width,ce.height)}for(let ce=0,Oe=me.length;ce<Oe;ce++)Y=me[ce],ue?De&&t.texSubImage2D(n.TEXTURE_2D,ce,0,0,pe,R,Y):t.texImage2D(n.TEXTURE_2D,ce,J,pe,R,Y);v.generateMipmaps=!1}else if(ue){if(fe){let ce=Ue(K);t.texStorage2D(n.TEXTURE_2D,Ze,J,ce.width,ce.height)}De&&t.texSubImage2D(n.TEXTURE_2D,0,0,0,pe,R,K)}else t.texImage2D(n.TEXTURE_2D,0,J,pe,R,K);I(v)&&v.mipmapsAutoUpdate===!0&&w(ae),ye.__version=de.version,v.onUpdate&&v.onUpdate(v)}M.__version=v.version}function It(M,v,V){if(v.image.length!==6)return;let ae=ze(M,v),Q=v.source;t.bindTexture(n.TEXTURE_CUBE_MAP,M.__webglTexture,n.TEXTURE0+V);let de=i.get(Q);if(Q.version!==de.__version||ae===!0){t.activeTexture(n.TEXTURE0+V);let ye=st.getPrimaries(st.workingColorSpace),X=v.colorSpace===Fr?null:st.getPrimaries(v.colorSpace),K=v.colorSpace===Fr||ye===X?n.NONE:n.BROWSER_DEFAULT_WEBGL;t.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,v.flipY),t.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,v.premultiplyAlpha),t.pixelStorei(n.UNPACK_ALIGNMENT,v.unpackAlignment),t.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,K);let pe=v.isCompressedTexture||v.image[0].isCompressedTexture,R=v.image[0]&&v.image[0].isDataTexture,J=[];for(let Se=0;Se<6;Se++)!pe&&!R?J[Se]=S(v.image[Se],!0,r.maxCubemapSize):J[Se]=R?v.image[Se].image:v.image[Se],J[Se]=Pe(v,J[Se]);let Y=J[0],me=o.convert(v.format,v.colorSpace),ue=o.convert(v.type),fe=C(v.internalFormat,me,ue,v.normalized,v.colorSpace),De=v.isVideoTexture!==!0,Ze=de.__version===void 0||ae===!0,ce=Q.dataReady,Oe=E(v,Y);Le(n.TEXTURE_CUBE_MAP,v);let Xe;if(v.isDepthTexture){if(fe=y(v.format===Lr,v.type),Ze)if(De)t.texStorage2D(n.TEXTURE_CUBE_MAP,1,fe,Y.width,Y.height);else for(let Se=0;Se<6;Se++)t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,0,fe,Y.width,Y.height,0,me,ue,null)}else if(pe){De&&Ze&&t.texStorage2D(n.TEXTURE_CUBE_MAP,Oe,fe,Y.width,Y.height);for(let Se=0;Se<6;Se++){Xe=J[Se].mipmaps;for(let Et=0;Et<Xe.length;Et++){let tn=Xe[Et];v.format!==Gi?me!==null?De?ce&&t.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et,0,0,tn.width,tn.height,me,tn.data):t.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et,fe,tn.width,tn.height,0,tn.data):ke("WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):De?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et,0,0,tn.width,tn.height,me,ue,tn.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et,fe,tn.width,tn.height,0,me,ue,tn.data)}}}else{if(Xe=v.mipmaps,De&&Ze){Xe.length>0&&Oe++;let Se=Ue(J[0]);t.texStorage2D(n.TEXTURE_CUBE_MAP,Oe,fe,Se.width,Se.height)}for(let Se=0;Se<6;Se++)if(R){De?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,0,0,0,J[Se].width,J[Se].height,me,ue,J[Se].data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,0,fe,J[Se].width,J[Se].height,0,me,ue,J[Se].data);for(let Et=0;Et<Xe.length;Et++){let kr=Xe[Et].image[Se].image;De?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et+1,0,0,kr.width,kr.height,me,ue,kr.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et+1,fe,kr.width,kr.height,0,me,ue,kr.data)}}else{De?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,0,0,0,me,ue,J[Se]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,0,fe,me,ue,J[Se]);for(let Et=0;Et<Xe.length;Et++){let tn=Xe[Et];De?ce&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et+1,0,0,me,ue,tn.image[Se]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Se,Et+1,fe,me,ue,tn.image[Se])}}}I(v)&&v.mipmapsAutoUpdate===!0&&w(n.TEXTURE_CUBE_MAP),de.__version=Q.version,v.onUpdate&&v.onUpdate(v)}M.__version=v.version}function ut(M,v,V,ae,Q,de){let ye=o.convert(V.format,V.colorSpace),X=o.convert(V.type),K=C(V.internalFormat,ye,X,V.normalized,V.colorSpace),pe=i.get(v),R=i.get(V);if(R.__renderTarget=v,!pe.__hasExternalTextures){let J=Math.max(1,v.width>>de),Y=Math.max(1,v.height>>de);Q===n.TEXTURE_3D||Q===n.TEXTURE_2D_ARRAY?t.texImage3D(Q,de,K,J,Y,v.depth,0,ye,X,null):t.texImage2D(Q,de,K,J,Y,0,ye,X,null)}t.bindFramebuffer(n.FRAMEBUFFER,M),_e(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,ae,Q,R.__webglTexture,0,At(v)):(Q===n.TEXTURE_2D||Q>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&Q<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,ae,Q,R.__webglTexture,de),t.bindFramebuffer(n.FRAMEBUFFER,null)}function en(M,v,V){if(n.bindRenderbuffer(n.RENDERBUFFER,M),v.depthBuffer){let ae=v.depthTexture,Q=ae&&ae.isDepthTexture?ae.type:null,de=y(v.stencilBuffer,Q),ye=v.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;_e(v)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,At(v),de,v.width,v.height):V?n.renderbufferStorageMultisample(n.RENDERBUFFER,At(v),de,v.width,v.height):n.renderbufferStorage(n.RENDERBUFFER,de,v.width,v.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,ye,n.RENDERBUFFER,M)}else{let ae=v.textures;for(let Q=0;Q<ae.length;Q++){let de=ae[Q],ye=o.convert(de.format,de.colorSpace),X=o.convert(de.type),K=C(de.internalFormat,ye,X,de.normalized,de.colorSpace);_e(v)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,At(v),K,v.width,v.height):V?n.renderbufferStorageMultisample(n.RENDERBUFFER,At(v),K,v.width,v.height):n.renderbufferStorage(n.RENDERBUFFER,K,v.width,v.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function St(M,v,V){let ae=v.isWebGLCubeRenderTarget===!0;if(t.bindFramebuffer(n.FRAMEBUFFER,M),!(v.depthTexture&&v.depthTexture.isDepthTexture))throw new Error("THREE.WebGLTextures: renderTarget.depthTexture must be an instance of THREE.DepthTexture.");let Q=i.get(v.depthTexture);Q.__renderTarget=v;let de=ae?v.depthTexture.image[0]:v.depthTexture.image;(!Q.__webglTexture||de.width!==v.width||de.height!==v.height)&&(de.width=v.width,de.height=v.height,v.depthTexture.needsUpdate=!0),ae?ne(v.depthTexture,0):te(v.depthTexture,0);let ye=Q.__webglTexture,X=At(v),K=ae?n.TEXTURE_CUBE_MAP_POSITIVE_X+V:n.TEXTURE_2D,pe=v.depthTexture.format===Lr?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;if(v.depthTexture.format===Dr)_e(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,pe,K,ye,0,X):n.framebufferTexture2D(n.FRAMEBUFFER,pe,K,ye,0);else if(v.depthTexture.format===Lr)_e(v)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,pe,K,ye,0,X):n.framebufferTexture2D(n.FRAMEBUFFER,pe,K,ye,0);else throw new Error("THREE.WebGLTextures: Unknown depthTexture format.")}function Un(M){let v=i.get(M),V=M.isWebGLCubeRenderTarget===!0;if(v.__boundDepthTexture!==M.depthTexture){let ae=M.depthTexture;if(v.__depthDisposeCallback&&v.__depthDisposeCallback(),ae){let Q=()=>{delete v.__boundDepthTexture,delete v.__depthDisposeCallback,ae.removeEventListener("dispose",Q)};ae.addEventListener("dispose",Q),v.__depthDisposeCallback=Q}v.__boundDepthTexture=ae}if(M.depthTexture&&!v.__autoAllocateDepthBuffer)if(V)for(let ae=0;ae<6;ae++)St(v.__webglFramebuffer[ae],M,ae);else M.texture.mipmaps.length>0?St(v.__webglFramebuffer[0],M,0):St(v.__webglFramebuffer,M,0);else if(V){v.__webglDepthbuffer=[];for(let ae=0;ae<6;ae++)if(t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer[ae]),v.__webglDepthbuffer[ae]===void 0)v.__webglDepthbuffer[ae]=n.createRenderbuffer(),en(v.__webglDepthbuffer[ae],M,!1);else{let Q=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,de=v.__webglDepthbuffer[ae];n.bindRenderbuffer(n.RENDERBUFFER,de),n.framebufferRenderbuffer(n.FRAMEBUFFER,Q,n.RENDERBUFFER,de)}}else if(M.texture.mipmaps.length>0?t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer[0]):t.bindFramebuffer(n.FRAMEBUFFER,v.__webglFramebuffer),v.__webglDepthbuffer===void 0)v.__webglDepthbuffer=n.createRenderbuffer(),en(v.__webglDepthbuffer,M,!1);else{let Q=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,de=v.__webglDepthbuffer;n.bindRenderbuffer(n.RENDERBUFFER,de),n.framebufferRenderbuffer(n.FRAMEBUFFER,Q,n.RENDERBUFFER,de)}t.bindFramebuffer(n.FRAMEBUFFER,null)}function Bn(M,v,V){let ae=i.get(M);v!==void 0&&ut(ae.__webglFramebuffer,M,M.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),V!==void 0&&Un(M)}function Hn(M){let v=M.texture,V=i.get(M),ae=i.get(v);M.addEventListener("dispose",U),k(M);let Q=M.textures,de=M.isWebGLCubeRenderTarget===!0,ye=Q.length>1;if(ye||(ae.__webglTexture===void 0&&(ae.__webglTexture=n.createTexture()),ae.__version=v.version,s.memory.textures++),de){V.__webglFramebuffer=[];for(let X=0;X<6;X++)if(v.mipmaps.length>0){V.__webglFramebuffer[X]=[];for(let K=0;K<v.mipmaps.length;K++)V.__webglFramebuffer[X][K]=n.createFramebuffer()}else V.__webglFramebuffer[X]=n.createFramebuffer()}else{if(v.mipmaps.length>0){V.__webglFramebuffer=[];for(let X=0;X<v.mipmaps.length;X++)V.__webglFramebuffer[X]=n.createFramebuffer()}else V.__webglFramebuffer=n.createFramebuffer();if(ye)for(let X=0,K=Q.length;X<K;X++){let pe=i.get(Q[X]);pe.__webglTexture===void 0&&(pe.__webglTexture=n.createTexture(),s.memory.textures++)}if(M.samples>0&&_e(M)===!1){V.__webglMultisampledFramebuffer=n.createFramebuffer(),V.__webglColorRenderbuffer=[],t.bindFramebuffer(n.FRAMEBUFFER,V.__webglMultisampledFramebuffer);for(let X=0;X<Q.length;X++){let K=Q[X];V.__webglColorRenderbuffer[X]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,V.__webglColorRenderbuffer[X]);let pe=o.convert(K.format,K.colorSpace),R=o.convert(K.type),J=C(K.internalFormat,pe,R,K.normalized,K.colorSpace,M.isXRRenderTarget===!0),Y=At(M);n.renderbufferStorageMultisample(n.RENDERBUFFER,Y,J,M.width,M.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+X,n.RENDERBUFFER,V.__webglColorRenderbuffer[X])}n.bindRenderbuffer(n.RENDERBUFFER,null),M.depthBuffer&&(V.__webglDepthRenderbuffer=n.createRenderbuffer(),en(V.__webglDepthRenderbuffer,M,!0)),t.bindFramebuffer(n.FRAMEBUFFER,null)}}if(de){t.bindTexture(n.TEXTURE_CUBE_MAP,ae.__webglTexture),Le(n.TEXTURE_CUBE_MAP,v);for(let X=0;X<6;X++)if(v.mipmaps.length>0)for(let K=0;K<v.mipmaps.length;K++)ut(V.__webglFramebuffer[X][K],M,v,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+X,K);else ut(V.__webglFramebuffer[X],M,v,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+X,0);I(v)?w(n.TEXTURE_CUBE_MAP):v.mipmaps.length>0&&n.texParameteri(n.TEXTURE_CUBE_MAP,n.TEXTURE_MAX_LEVEL,v.mipmaps.length-1),t.unbindTexture()}else if(ye){for(let X=0,K=Q.length;X<K;X++){let pe=Q[X],R=i.get(pe),J=n.TEXTURE_2D;(M.isWebGL3DRenderTarget||M.isWebGLArrayRenderTarget)&&(J=M.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),t.bindTexture(J,R.__webglTexture),Le(J,pe),ut(V.__webglFramebuffer,M,pe,n.COLOR_ATTACHMENT0+X,J,0),I(pe)&&w(J)}t.unbindTexture()}else{let X=n.TEXTURE_2D;if((M.isWebGL3DRenderTarget||M.isWebGLArrayRenderTarget)&&(X=M.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),t.bindTexture(X,ae.__webglTexture),Le(X,v),v.mipmaps.length>0)for(let K=0;K<v.mipmaps.length;K++)ut(V.__webglFramebuffer[K],M,v,n.COLOR_ATTACHMENT0,X,K);else ut(V.__webglFramebuffer,M,v,n.COLOR_ATTACHMENT0,X,0);I(v)?w(X):v.mipmaps.length>0&&n.texParameteri(X,n.TEXTURE_MAX_LEVEL,v.mipmaps.length-1),t.unbindTexture()}M.depthBuffer&&Un(M)}function O(M){let v=M.textures;for(let V=0,ae=v.length;V<ae;V++){let Q=v[V];if(I(Q)&&Q.mipmapsAutoUpdate===!0){let de=A(M),ye=i.get(Q).__webglTexture;t.bindTexture(de,ye),w(de),t.unbindTexture()}}}let Vn=[];function Tt(M){if(M.samples>0){if(_e(M)===!1){let v=M.textures,V=M.width,ae=M.height,Q=n.COLOR_BUFFER_BIT,de=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,ye=i.get(M),X=v.length>1;if(X)for(let pe=0;pe<v.length;pe++)t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.RENDERBUFFER,null),t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.TEXTURE_2D,null,0);t.bindFramebuffer(n.READ_FRAMEBUFFER,ye.__webglMultisampledFramebuffer),M.texture.mipmaps.length>0?t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ye.__webglFramebuffer[0]):t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ye.__webglFramebuffer);for(let pe=0;pe<v.length;pe++){if(M.resolveDepthBuffer&&(M.depthBuffer&&(Q|=n.DEPTH_BUFFER_BIT),M.stencilBuffer&&M.resolveStencilBuffer&&(Q|=n.STENCIL_BUFFER_BIT)),X){n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,ye.__webglColorRenderbuffer[pe]);let R=i.get(v[pe]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,R,0)}n.blitFramebuffer(0,0,V,ae,0,0,V,ae,Q,n.NEAREST),c===!0&&(Vn.length=0,Vn.push(n.COLOR_ATTACHMENT0+pe),M.depthBuffer&&M.storeMultisampledDepthBuffer===!1&&Vn.push(de),n.invalidateFramebuffer(n.READ_FRAMEBUFFER,Vn))}if(t.bindFramebuffer(n.READ_FRAMEBUFFER,null),t.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),X)for(let pe=0;pe<v.length;pe++){t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.RENDERBUFFER,ye.__webglColorRenderbuffer[pe]);let R=i.get(v[pe]).__webglTexture;t.bindFramebuffer(n.FRAMEBUFFER,ye.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+pe,n.TEXTURE_2D,R,0)}t.bindFramebuffer(n.DRAW_FRAMEBUFFER,ye.__webglMultisampledFramebuffer)}else if(M.depthBuffer&&M.storeMultisampledDepthBuffer===!1&&c){let v=M.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[v])}}}function At(M){return Math.min(r.maxSamples,M.samples)}function _e(M){let v=i.get(M);return M.samples>0&&e.has("WEBGL_multisampled_render_to_texture")===!0&&v.__useRenderToTexture!==!1}function Ut(M){let v=s.render.frame;u.get(M)!==v&&(u.set(M,v),M.update())}function Pe(M,v){let V=M.colorSpace,ae=M.format,Q=M.type;return M.isCompressedTexture===!0||M.isVideoTexture===!0||V!==hl&&V!==Fr&&(st.getTransfer(V)===xt?(ae!==Gi||Q!==Xn)&&ke("WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):He("WebGLTextures: Unsupported texture color space:",V)),v}function Ue(M){return typeof HTMLImageElement<"u"&&M instanceof HTMLImageElement?(l.width=M.naturalWidth||M.width,l.height=M.naturalHeight||M.height):typeof VideoFrame<"u"&&M instanceof VideoFrame?(l.width=M.displayWidth,l.height=M.displayHeight):(l.width=M.width,l.height=M.height),l}this.allocateTextureUnit=le,this.resetTextureUnits=T,this.getTextureUnits=b,this.setTextureUnits=ee,this.setTexture2D=te,this.setTexture2DArray=ie,this.setTexture3D=re,this.setTextureCube=ne,this.rebindTextures=Bn,this.setupRenderTarget=Hn,this.updateRenderTargetMipmap=O,this.updateMultisampleRenderTarget=Tt,this.setupDepthRenderbuffer=Un,this.setupFrameBufferTexture=ut,this.useMultisampledRTT=_e,this.dispose=j}function uU(n,e){function t(i,r=Fr){let o,s=st.getTransfer(r);if(i===Xn)return n.UNSIGNED_BYTE;if(i===Rh)return n.UNSIGNED_SHORT_4_4_4_4;if(i===Dh)return n.UNSIGNED_SHORT_5_5_5_1;if(i===Xv)return n.UNSIGNED_INT_5_9_9_9_REV;if(i===Zv)return n.UNSIGNED_INT_10F_11F_11F_REV;if(i===qv)return n.BYTE;if(i===Yv)return n.SHORT;if(i===ja)return n.UNSIGNED_SHORT;if(i===Ah)return n.INT;if(i===Vi)return n.UNSIGNED_INT;if(i===xi)return n.FLOAT;if(i===zi)return n.HALF_FLOAT;if(i===Kv)return n.ALPHA;if(i===Jv)return n.RGB;if(i===Gi)return n.RGBA;if(i===Dr)return n.DEPTH_COMPONENT;if(i===Lr)return n.DEPTH_STENCIL;if(i===Nh)return n.RED;if(i===Ph)return n.RED_INTEGER;if(i===yo)return n.RG;if(i===Oh)return n.RG_INTEGER;if(i===Lh)return n.RGBA_INTEGER;if(i===kl||i===Ul||i===Bl||i===Hl)if(s===xt)if(o=e.get("WEBGL_compressed_texture_s3tc_srgb"),o!==null){if(i===kl)return o.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(i===Ul)return o.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(i===Bl)return o.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(i===Hl)return o.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(o=e.get("WEBGL_compressed_texture_s3tc"),o!==null){if(i===kl)return o.COMPRESSED_RGB_S3TC_DXT1_EXT;if(i===Ul)return o.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(i===Bl)return o.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(i===Hl)return o.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(i===Fh||i===kh||i===Uh||i===Bh)if(o=e.get("WEBGL_compressed_texture_pvrtc"),o!==null){if(i===Fh)return o.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(i===kh)return o.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(i===Uh)return o.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(i===Bh)return o.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(i===Hh||i===Vh||i===zh||i===Gh||i===jh||i===Vl||i===Wh)if(o=e.get("WEBGL_compressed_texture_etc"),o!==null){if(i===Hh||i===Vh)return s===xt?o.COMPRESSED_SRGB8_ETC2:o.COMPRESSED_RGB8_ETC2;if(i===zh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:o.COMPRESSED_RGBA8_ETC2_EAC;if(i===Gh)return o.COMPRESSED_R11_EAC;if(i===jh)return o.COMPRESSED_SIGNED_R11_EAC;if(i===Vl)return o.COMPRESSED_RG11_EAC;if(i===Wh)return o.COMPRESSED_SIGNED_RG11_EAC}else return null;if(i===$h||i===qh||i===Yh||i===Xh||i===Zh||i===Kh||i===Jh||i===Qh||i===ep||i===tp||i===np||i===ip||i===rp||i===op)if(o=e.get("WEBGL_compressed_texture_astc"),o!==null){if(i===$h)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:o.COMPRESSED_RGBA_ASTC_4x4_KHR;if(i===qh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:o.COMPRESSED_RGBA_ASTC_5x4_KHR;if(i===Yh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:o.COMPRESSED_RGBA_ASTC_5x5_KHR;if(i===Xh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:o.COMPRESSED_RGBA_ASTC_6x5_KHR;if(i===Zh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:o.COMPRESSED_RGBA_ASTC_6x6_KHR;if(i===Kh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:o.COMPRESSED_RGBA_ASTC_8x5_KHR;if(i===Jh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:o.COMPRESSED_RGBA_ASTC_8x6_KHR;if(i===Qh)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:o.COMPRESSED_RGBA_ASTC_8x8_KHR;if(i===ep)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:o.COMPRESSED_RGBA_ASTC_10x5_KHR;if(i===tp)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:o.COMPRESSED_RGBA_ASTC_10x6_KHR;if(i===np)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:o.COMPRESSED_RGBA_ASTC_10x8_KHR;if(i===ip)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:o.COMPRESSED_RGBA_ASTC_10x10_KHR;if(i===rp)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:o.COMPRESSED_RGBA_ASTC_12x10_KHR;if(i===op)return s===xt?o.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:o.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(i===sp||i===ap||i===cp)if(o=e.get("EXT_texture_compression_bptc"),o!==null){if(i===sp)return s===xt?o.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:o.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(i===ap)return o.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(i===cp)return o.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(i===lp||i===up||i===zl||i===dp)if(o=e.get("EXT_texture_compression_rgtc"),o!==null){if(i===lp)return o.COMPRESSED_RED_RGTC1_EXT;if(i===up)return o.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(i===zl)return o.COMPRESSED_RED_GREEN_RGTC2_EXT;if(i===dp)return o.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return i===hs?n.UNSIGNED_INT_24_8:n[i]!==void 0?n[i]:null}return{convert:t}}var dU=`
void main() {

	gl_Position = vec4( position, 1.0 );

}`,fU=`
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

}`,x0=class{constructor(){this.texture=null,this.mesh=null,this.depthNear=0,this.depthFar=0}init(e,t){if(this.texture===null){let i=new Tl(e.texture);(e.depthNear!==t.depthNear||e.depthFar!==t.depthFar)&&(this.depthNear=e.depthNear,this.depthFar=e.depthFar),this.texture=i}}getMesh(e){if(this.texture!==null&&this.mesh===null){let t=e.cameras[0].viewport,i=new or({vertexShader:dU,fragmentShader:fU,uniforms:{depthColor:{value:this.texture},depthWidth:{value:t.z},depthHeight:{value:t.w}}});this.mesh=new lt(new Yn(20,20),i)}return this.mesh}reset(){this.texture=null,this.mesh=null}getDepthTexture(){return this.texture}},S0=class extends ir{constructor(e,t){super();let i=this,r=null,o=1,s=null,a="local-floor",c=1,l=null,u=null,d=null,f=null,h=null,g=null,_=typeof XRWebGLBinding<"u",p=new x0,m={},S=t.getContextAttributes(),I=null,w=null,A=[],C=[],y=new et,E=null,k=null,P=new In;P.viewport=new Lt;let L=new In;L.viewport=new Lt;let U=[P,L],$=new bh,N=null,j=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(H){let te=A[H];return te===void 0&&(te=new Oa,A[H]=te),te.getTargetRaySpace()},this.getControllerGrip=function(H){let te=A[H];return te===void 0&&(te=new Oa,A[H]=te),te.getGripSpace()},this.getHand=function(H){let te=A[H];return te===void 0&&(te=new Oa,A[H]=te),te.getHandSpace()};function Z(H){let te=C.indexOf(H.inputSource);if(te===-1)return;let ie=A[te];ie!==void 0&&(ie.update(H.inputSource,H.frame,l||s),ie.dispatchEvent({type:H.type,data:H.inputSource}))}function G(){r.removeEventListener("select",Z),r.removeEventListener("selectstart",Z),r.removeEventListener("selectend",Z),r.removeEventListener("squeeze",Z),r.removeEventListener("squeezestart",Z),r.removeEventListener("squeezeend",Z),r.removeEventListener("end",G),r.removeEventListener("inputsourceschange",se);for(let H=0;H<A.length;H++){let te=C[H];te!==null&&(C[H]=null,A[H].disconnect(te))}N=null,j=null,p.reset();for(let H in m)delete m[H];if(e.setRenderTarget(I),h=null,f=null,d=null,r=null,w=null,le.stop(),i.isPresenting=!1,e.setPixelRatio(E),e.setSize(y.width,y.height,!1),k!==null){let H=k.camera;H.fov=k.fov,H.zoom=k.zoom,H.updateProjectionMatrix(),k=null}i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(H){o=H,i.isPresenting===!0&&ke("WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(H){a=H,i.isPresenting===!0&&ke("WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return l||s},this.setReferenceSpace=function(H){l=H},this.getBaseLayer=function(){return f!==null?f:h},this.getBinding=function(){return d===null&&_&&(d=new XRWebGLBinding(r,t)),d},this.getFrame=function(){return g},this.getSession=function(){return r},this.setSession=async function(H){if(r=H,r!==null){if(I=e.getRenderTarget(),r.addEventListener("select",Z),r.addEventListener("selectstart",Z),r.addEventListener("selectend",Z),r.addEventListener("squeeze",Z),r.addEventListener("squeezestart",Z),r.addEventListener("squeezeend",Z),r.addEventListener("end",G),r.addEventListener("inputsourceschange",se),S.xrCompatible!==!0&&await t.makeXRCompatible(),E=e.getPixelRatio(),e.getSize(y),_&&"createProjectionLayer"in XRWebGLBinding.prototype){let ie=null,re=null,ne=null;S.depth&&(ne=S.stencil?t.DEPTH24_STENCIL8:t.DEPTH_COMPONENT24,ie=S.stencil?Lr:Dr,re=S.stencil?hs:Vi);let be={colorFormat:t.RGBA8,depthFormat:ne,scaleFactor:o};d=this.getBinding(),f=d.createProjectionLayer(be),r.updateRenderState({layers:[f]}),e.setPixelRatio(1),e.setSize(f.textureWidth,f.textureHeight,!1),w=new ni(f.textureWidth,f.textureHeight,{format:Gi,type:Xn,depthTexture:new Pr(f.textureWidth,f.textureHeight,re,void 0,void 0,void 0,void 0,void 0,void 0,ie),stencilBuffer:S.stencil,colorSpace:e.outputColorSpace,samples:S.antialias?4:0,resolveDepthBuffer:f.ignoreDepthValues===!1,resolveStencilBuffer:f.ignoreDepthValues===!1,storeMultisampledDepthBuffer:f.ignoreDepthValues===!1,storeMultisampledStencilBuffer:f.ignoreDepthValues===!1})}else{let ie={antialias:S.antialias,alpha:!0,depth:S.depth,stencil:S.stencil,framebufferScaleFactor:o};h=new XRWebGLLayer(r,t,ie),r.updateRenderState({baseLayer:h}),e.setPixelRatio(1),e.setSize(h.framebufferWidth,h.framebufferHeight,!1),w=new ni(h.framebufferWidth,h.framebufferHeight,{format:Gi,type:Xn,colorSpace:e.outputColorSpace,stencilBuffer:S.stencil,resolveDepthBuffer:h.ignoreDepthValues===!1,resolveStencilBuffer:h.ignoreDepthValues===!1,storeMultisampledDepthBuffer:h.ignoreDepthValues===!1,storeMultisampledStencilBuffer:h.ignoreDepthValues===!1})}w.isXRRenderTarget=!0,this.setFoveation(c),l=null,s=await r.requestReferenceSpace(a),le.setContext(r),le.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}},this.getEnvironmentBlendMode=function(){if(r!==null)return r.environmentBlendMode},this.getDepthTexture=function(){return p.getDepthTexture()};function se(H){for(let te=0;te<H.removed.length;te++){let ie=H.removed[te],re=C.indexOf(ie);re>=0&&(C[re]=null,A[re].disconnect(ie))}for(let te=0;te<H.added.length;te++){let ie=H.added[te],re=C.indexOf(ie);if(re===-1){for(let be=0;be<A.length;be++)if(be>=C.length){C.push(ie),re=be;break}else if(C[be]===null){C[be]=ie,re=be;break}if(re===-1)break}let ne=A[re];ne&&ne.connect(ie)}}function q(H,te){te===null?H.matrixWorld.copy(H.matrix):H.matrixWorld.multiplyMatrices(te.matrixWorld,H.matrix),H.matrixWorldInverse.copy(H.matrixWorld).invert()}this.updateCamera=function(H){if(r===null)return;let te=H.near,ie=H.far;p.texture!==null&&(p.depthNear>0&&(te=p.depthNear),p.depthFar>0&&(ie=p.depthFar)),$.near=L.near=P.near=te,$.far=L.far=P.far=ie,(N!==$.near||j!==$.far)&&(r.updateRenderState({depthNear:$.near,depthFar:$.far}),N=$.near,j=$.far),$.layers.mask=H.layers.mask|6,P.layers.mask=$.layers.mask&-5,L.layers.mask=$.layers.mask&-3;let re=H.parent,ne=$.cameras;q($,re);for(let be=0;be<ne.length;be++)q(ne[be],re);$.projectionMatrix.copy(P.projectionMatrix),$.projectionMatrixInverse.copy(P.projectionMatrixInverse),k===null&&H.isPerspectiveCamera&&(k={camera:H,fov:H.fov,zoom:H.zoom}),T(H,$,re)};function T(H,te,ie){ie===null?H.matrix.copy(te.matrixWorld):(H.matrix.copy(ie.matrixWorld),H.matrix.invert(),H.matrix.multiply(te.matrixWorld)),H.matrix.decompose(H.position,H.quaternion,H.scale),H.updateMatrixWorld(!0),H.projectionMatrix.copy(te.projectionMatrix),H.projectionMatrixInverse.copy(te.projectionMatrixInverse),H.isPerspectiveCamera&&(H.fov=Na*2*Math.atan(1/H.projectionMatrix.elements[5]),H.zoom=1)}this.getCamera=function(){return $},this.getFoveation=function(){if(!(f===null&&h===null))return c},this.setFoveation=function(H){c=H,f!==null&&(f.fixedFoveation=H),h!==null&&h.fixedFoveation!==void 0&&(h.fixedFoveation=H)},this.hasDepthSensing=function(){return p.texture!==null},this.getDepthSensingMesh=function(){return p.getMesh($)},this.getCameraTexture=function(H){return m[H]};let b=null;function ee(H,te){if(u=te.getViewerPose(l||s),g=te,u!==null){let ie=u.views;h!==null&&(e.setRenderTargetFramebuffer(w,h.framebuffer),e.setRenderTarget(w));let re=!1;ie.length!==$.cameras.length&&($.cameras.length=0,re=!0);for(let xe=0;xe<ie.length;xe++){let Le=ie[xe],ze=null;if(h!==null)ze=h.getViewport(Le);else{let ft=d.getViewSubImage(f,Le);ze=ft.viewport,xe===0&&(e.setRenderTargetTextures(w,ft.colorTexture,ft.depthStencilTexture),e.setRenderTarget(w))}let we=U[xe];we===void 0&&(we=new In,we.layers.enable(xe),we.viewport=new Lt,U[xe]=we),we.matrix.fromArray(Le.transform.matrix),we.matrix.decompose(we.position,we.quaternion,we.scale),we.projectionMatrix.fromArray(Le.projectionMatrix),we.projectionMatrixInverse.copy(we.projectionMatrix).invert(),we.viewport.set(ze.x,ze.y,ze.width,ze.height),xe===0&&($.matrix.copy(we.matrix),$.matrix.decompose($.position,$.quaternion,$.scale)),re===!0&&$.cameras.push(we)}let ne=r.enabledFeatures;if(ne&&ne.includes("depth-sensing")&&r.depthUsage=="gpu-optimized"&&_){d=i.getBinding();let xe=d.getDepthInformation(ie[0]);xe&&xe.isValid&&xe.texture&&p.init(xe,r.renderState)}if(ne&&ne.includes("camera-access")&&_){e.state.unbindTexture(),d=i.getBinding();for(let xe=0;xe<ie.length;xe++){let Le=ie[xe].camera;if(Le){let ze=m[Le];ze||(ze=new Tl,m[Le]=ze);let we=d.getCameraImage(Le);ze.sourceTexture=we}}}}for(let ie=0;ie<A.length;ie++){let re=C[ie],ne=A[ie];re!==null&&ne!==void 0&&ne.update(re,te,l||s)}b&&b(H,te),te.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:te}),g=null}let le=new Zw;le.setAnimationLoop(ee),this.setAnimationLoop=function(H){b=H},this.dispose=function(){}}},hU=new wt,sT=new Ve;sT.set(-1,0,0,0,1,0,0,0,1);function pU(n,e){function t(p,m){p.matrixAutoUpdate===!0&&p.updateMatrix(),m.value.copy(p.matrix)}function i(p,m){m.color.getRGB(p.fogColor.value,c0(n)),m.isFog?(p.fogNear.value=m.near,p.fogFar.value=m.far):m.isFogExp2&&(p.fogDensity.value=m.density)}function r(p,m,S,I,w){m.isNodeMaterial?m.uniformsNeedUpdate=!1:m.isMeshBasicMaterial?o(p,m):m.isMeshLambertMaterial?(o(p,m),m.envMap&&(p.envMapIntensity.value=m.envMapIntensity)):m.isMeshToonMaterial?(o(p,m),d(p,m)):m.isMeshPhongMaterial?(o(p,m),u(p,m),m.envMap&&(p.envMapIntensity.value=m.envMapIntensity)):m.isMeshStandardMaterial?(o(p,m),f(p,m),m.isMeshPhysicalMaterial&&h(p,m,w)):m.isMeshMatcapMaterial?(o(p,m),g(p,m)):m.isMeshDepthMaterial?o(p,m):m.isMeshDistanceMaterial?(o(p,m),_(p,m)):m.isMeshNormalMaterial?o(p,m):m.isLineBasicMaterial?(s(p,m),m.isLineDashedMaterial&&a(p,m)):m.isPointsMaterial?c(p,m,S,I):m.isSpriteMaterial?l(p,m):m.isShadowMaterial?(p.color.value.copy(m.color),p.opacity.value=m.opacity):m.isShaderMaterial&&(m.uniformsNeedUpdate=!1)}function o(p,m){p.opacity.value=m.opacity,m.color&&p.diffuse.value.copy(m.color),m.emissive&&p.emissive.value.copy(m.emissive).multiplyScalar(m.emissiveIntensity),m.map&&(p.map.value=m.map,t(m.map,p.mapTransform)),m.alphaMap&&(p.alphaMap.value=m.alphaMap,t(m.alphaMap,p.alphaMapTransform)),m.bumpMap&&(p.bumpMap.value=m.bumpMap,t(m.bumpMap,p.bumpMapTransform),p.bumpScale.value=m.bumpScale,m.side===xn&&(p.bumpScale.value*=-1)),m.normalMap&&(p.normalMap.value=m.normalMap,t(m.normalMap,p.normalMapTransform),p.normalScale.value.copy(m.normalScale),m.side===xn&&p.normalScale.value.negate()),m.displacementMap&&(p.displacementMap.value=m.displacementMap,t(m.displacementMap,p.displacementMapTransform),p.displacementScale.value=m.displacementScale,p.displacementBias.value=m.displacementBias),m.emissiveMap&&(p.emissiveMap.value=m.emissiveMap,t(m.emissiveMap,p.emissiveMapTransform)),m.specularMap&&(p.specularMap.value=m.specularMap,t(m.specularMap,p.specularMapTransform)),m.alphaTest>0&&(p.alphaTest.value=m.alphaTest);let S=e.get(m),I=S.envMap,w=S.envMapRotation;I&&(p.envMap.value=I,p.envMapRotation.value.setFromMatrix4(hU.makeRotationFromEuler(w)).transpose(),I.isCubeTexture&&I.isRenderTargetTexture===!1&&p.envMapRotation.value.premultiply(sT),p.reflectivity.value=m.reflectivity,p.ior.value=m.ior,p.refractionRatio.value=m.refractionRatio),m.lightMap&&(p.lightMap.value=m.lightMap,p.lightMapIntensity.value=m.lightMapIntensity,t(m.lightMap,p.lightMapTransform)),m.aoMap&&(p.aoMap.value=m.aoMap,p.aoMapIntensity.value=m.aoMapIntensity,t(m.aoMap,p.aoMapTransform))}function s(p,m){p.diffuse.value.copy(m.color),p.opacity.value=m.opacity,m.map&&(p.map.value=m.map,t(m.map,p.mapTransform))}function a(p,m){p.dashSize.value=m.dashSize,p.totalSize.value=m.dashSize+m.gapSize,p.scale.value=m.scale}function c(p,m,S,I){p.diffuse.value.copy(m.color),p.opacity.value=m.opacity,p.size.value=m.size*S,p.scale.value=I*.5,m.map&&(p.map.value=m.map,t(m.map,p.uvTransform)),m.alphaMap&&(p.alphaMap.value=m.alphaMap,t(m.alphaMap,p.alphaMapTransform)),m.alphaTest>0&&(p.alphaTest.value=m.alphaTest)}function l(p,m){p.diffuse.value.copy(m.color),p.opacity.value=m.opacity,p.rotation.value=m.rotation,m.map&&(p.map.value=m.map,t(m.map,p.mapTransform)),m.alphaMap&&(p.alphaMap.value=m.alphaMap,t(m.alphaMap,p.alphaMapTransform)),m.alphaTest>0&&(p.alphaTest.value=m.alphaTest)}function u(p,m){p.specular.value.copy(m.specular),p.shininess.value=Math.max(m.shininess,1e-4)}function d(p,m){m.gradientMap&&(p.gradientMap.value=m.gradientMap)}function f(p,m){p.metalness.value=m.metalness,m.metalnessMap&&(p.metalnessMap.value=m.metalnessMap,t(m.metalnessMap,p.metalnessMapTransform)),p.roughness.value=m.roughness,m.roughnessMap&&(p.roughnessMap.value=m.roughnessMap,t(m.roughnessMap,p.roughnessMapTransform)),m.envMap&&(p.envMapIntensity.value=m.envMapIntensity)}function h(p,m,S){p.ior.value=m.ior,m.diffuseRoughness>0&&(p.diffuseRoughness.value=m.diffuseRoughness,m.diffuseRoughnessMap&&(p.diffuseRoughnessMap.value=m.diffuseRoughnessMap,t(m.diffuseRoughnessMap,p.diffuseRoughnessMapTransform))),m.sheen>0&&(p.sheenColor.value.copy(m.sheenColor).multiplyScalar(m.sheen),p.sheenRoughness.value=m.sheenRoughness,m.sheenColorMap&&(p.sheenColorMap.value=m.sheenColorMap,t(m.sheenColorMap,p.sheenColorMapTransform)),m.sheenRoughnessMap&&(p.sheenRoughnessMap.value=m.sheenRoughnessMap,t(m.sheenRoughnessMap,p.sheenRoughnessMapTransform))),m.clearcoat>0&&(p.clearcoat.value=m.clearcoat,p.clearcoatRoughness.value=m.clearcoatRoughness,m.clearcoatMap&&(p.clearcoatMap.value=m.clearcoatMap,t(m.clearcoatMap,p.clearcoatMapTransform)),m.clearcoatRoughnessMap&&(p.clearcoatRoughnessMap.value=m.clearcoatRoughnessMap,t(m.clearcoatRoughnessMap,p.clearcoatRoughnessMapTransform)),m.clearcoatNormalMap&&(p.clearcoatNormalMap.value=m.clearcoatNormalMap,t(m.clearcoatNormalMap,p.clearcoatNormalMapTransform),p.clearcoatNormalScale.value.copy(m.clearcoatNormalScale),m.side===xn&&p.clearcoatNormalScale.value.negate())),m.dispersion>0&&(p.dispersion.value=m.dispersion),m.retroreflectivity>0&&(p.retroreflectivity.value=m.retroreflectivity),m.iridescence>0&&(p.iridescence.value=m.iridescence,p.iridescenceIOR.value=m.iridescenceIOR,p.iridescenceThicknessMinimum.value=m.iridescenceThicknessMinimum,p.iridescenceThicknessMaximum.value=m.iridescenceThicknessMaximum,m.iridescenceMap&&(p.iridescenceMap.value=m.iridescenceMap,t(m.iridescenceMap,p.iridescenceMapTransform)),m.iridescenceThicknessMap&&(p.iridescenceThicknessMap.value=m.iridescenceThicknessMap,t(m.iridescenceThicknessMap,p.iridescenceThicknessMapTransform))),m.transmission>0&&(p.transmission.value=m.transmission,p.transmissionSamplerMap.value=S.texture,p.transmissionSamplerSize.value.set(S.width,S.height),m.transmissionMap&&(p.transmissionMap.value=m.transmissionMap,t(m.transmissionMap,p.transmissionMapTransform)),p.thickness.value=m.thickness,m.thicknessMap&&(p.thicknessMap.value=m.thicknessMap,t(m.thicknessMap,p.thicknessMapTransform)),p.attenuationDistance.value=m.attenuationDistance,p.attenuationColor.value.copy(m.attenuationColor)),m.anisotropy>0&&(p.anisotropyVector.value.set(m.anisotropy*Math.cos(m.anisotropyRotation),m.anisotropy*Math.sin(m.anisotropyRotation)),m.anisotropyMap&&(p.anisotropyMap.value=m.anisotropyMap,t(m.anisotropyMap,p.anisotropyMapTransform))),p.specularIntensity.value=m.specularIntensity,p.specularColor.value.copy(m.specularColor),m.specularColorMap&&(p.specularColorMap.value=m.specularColorMap,t(m.specularColorMap,p.specularColorMapTransform)),m.specularIntensityMap&&(p.specularIntensityMap.value=m.specularIntensityMap,t(m.specularIntensityMap,p.specularIntensityMapTransform))}function g(p,m){m.matcap&&(p.matcap.value=m.matcap)}function _(p,m){let S=e.get(m).light;p.referencePosition.value.setFromMatrixPosition(S.matrixWorld),p.nearDistance.value=S.shadow.camera.near,p.farDistance.value=S.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:r}}function mU(n,e,t,i){let r={},o={};function s(S,I){let w=I.program;i.uniformBlockBinding(S,w,r[S.id])}function a(S,I){let w=r[S.id];w===void 0&&(g(S),w=c(S),r[S.id]=w,S.addEventListener("dispose",p));let A=I.program;i.updateUBOMapping(S,A);let C=e.render.frame;o[S.id]!==C&&(l(S),o[S.id]=C)}function c(S){let I=n.createBuffer(),w=S.__size,A=S.usage;return n.bindBuffer(n.UNIFORM_BUFFER,I),n.bufferData(n.UNIFORM_BUFFER,w,A),n.bindBuffer(n.UNIFORM_BUFFER,null),I}function l(S){let I=r[S.id],w=S.uniforms,A=S.__cache;n.bindBuffer(n.UNIFORM_BUFFER,I);for(let C=0,y=w.length;C<y;C++){let E=w[C];if(Array.isArray(E))for(let k=0,P=E.length;k<P;k++)u(E[k],C,k,A);else u(E,C,0,A)}n.bindBuffer(n.UNIFORM_BUFFER,null)}function u(S,I,w,A){if(f(S,I,w,A)===!0){let C=S.__offset,y=S.value;if(Array.isArray(y)){let E=0;for(let k=0;k<y.length;k++){let P=y[k],L=_(P,!0);d(P,S.__data,E),E+=L.storage/Float32Array.BYTES_PER_ELEMENT}}else d(y,S.__data,0);n.bufferSubData(n.UNIFORM_BUFFER,C,S.__data)}}function d(S,I,w){typeof S=="number"||typeof S=="boolean"?I[w]=S:S.isMatrix3?(I[w]=S.elements[0],I[w+1]=S.elements[1],I[w+2]=S.elements[2],I[w+3]=0,I[w+4]=S.elements[3],I[w+5]=S.elements[4],I[w+6]=S.elements[5],I[w+7]=0,I[w+8]=S.elements[6],I[w+9]=S.elements[7],I[w+10]=S.elements[8],I[w+11]=0):ArrayBuffer.isView(S)?I.set(S.subarray(0,I.length-w),w):S.toArray(I,w)}function f(S,I,w,A){let C=S.value,y=I+"_"+w;if(Array.isArray(C)){A[y]===void 0&&(A[y]=[]);let E=A[y],k=!1;for(let P=0;P<C.length;P++)h(C[P],E,P)===!0&&(k=!0);return k}return h(C,A,y)}function h(S,I,w){if(I[w]===void 0)return typeof S=="number"||typeof S=="boolean"?I[w]=S:ArrayBuffer.isView(S)?I[w]=S.slice():I[w]=S.clone(),!0;{let A=I[w];if(typeof S=="number"||typeof S=="boolean"){if(A!==S)return I[w]=S,!0}else{if(ArrayBuffer.isView(S))return!0;if(A.equals(S)===!1)return A.copy(S),!0}}return!1}function g(S){let I=S.uniforms,w=0,A=16;for(let y=0,E=I.length;y<E;y++){let k=Array.isArray(I[y])?I[y]:[I[y]];for(let P=0,L=k.length;P<L;P++){let U=k[P],$=Array.isArray(U.value)?U.value:[U.value],N=Array.isArray(I[y])||Array.isArray(U.value),j=w;for(let G=0,se=$.length;G<se;G++){let q=$[G],T=_(q,N),b=w%A,ee=b%T.boundary,le=b+ee;w+=ee,le!==0&&A-le<T.storage&&(w+=A-le),G===0&&(j=w),w+=T.storage}let Z=U.type==="int"?Int32Array:U.type==="uint"?Uint32Array:Float32Array;U.__data=new Z((w-j)/Float32Array.BYTES_PER_ELEMENT),U.__offset=j}}let C=w%A;return C>0&&(w+=A-C),S.__size=w,S.__cache={},this}function _(S,I){let w={boundary:0,storage:0};return typeof S=="number"||typeof S=="boolean"?(w.boundary=4,w.storage=4):S.isVector2?(w.boundary=8,w.storage=8):S.isVector3||S.isColor?(w.boundary=16,w.storage=12):S.isVector4?(w.boundary=16,w.storage=16):S.isMatrix3?(w.boundary=16,w.storage=48):S.isMatrix4?(w.boundary=16,w.storage=64):S.isTexture?ke("WebGLRenderer: Texture samplers can not be part of an uniforms group."):ArrayBuffer.isView(S)?(w.boundary=16,w.storage=S.byteLength):ke("WebGLRenderer: Unsupported uniform value type.",S),I===!0&&(w.boundary=16,w.storage=Math.ceil(w.storage/16)*16),w}function p(S){let I=S.target;I.removeEventListener("dispose",p),n.deleteBuffer(r[I.id]),delete r[I.id],delete o[I.id]}function m(){for(let S in r)n.deleteBuffer(r[S]);r={},o={}}return{bind:s,update:a,dispose:m}}var gU=new Uint16Array([12469,15057,12620,14925,13266,14620,13807,14376,14323,13990,14545,13625,14713,13328,14840,12882,14931,12528,14996,12233,15039,11829,15066,11525,15080,11295,15085,10976,15082,10705,15073,10495,13880,14564,13898,14542,13977,14430,14158,14124,14393,13732,14556,13410,14702,12996,14814,12596,14891,12291,14937,11834,14957,11489,14958,11194,14943,10803,14921,10506,14893,10278,14858,9960,14484,14039,14487,14025,14499,13941,14524,13740,14574,13468,14654,13106,14743,12678,14818,12344,14867,11893,14889,11509,14893,11180,14881,10751,14852,10428,14812,10128,14765,9754,14712,9466,14764,13480,14764,13475,14766,13440,14766,13347,14769,13070,14786,12713,14816,12387,14844,11957,14860,11549,14868,11215,14855,10751,14825,10403,14782,10044,14729,9651,14666,9352,14599,9029,14967,12835,14966,12831,14963,12804,14954,12723,14936,12564,14917,12347,14900,11958,14886,11569,14878,11247,14859,10765,14828,10401,14784,10011,14727,9600,14660,9289,14586,8893,14508,8533,15111,12234,15110,12234,15104,12216,15092,12156,15067,12010,15028,11776,14981,11500,14942,11205,14902,10752,14861,10393,14812,9991,14752,9570,14682,9252,14603,8808,14519,8445,14431,8145,15209,11449,15208,11451,15202,11451,15190,11438,15163,11384,15117,11274,15055,10979,14994,10648,14932,10343,14871,9936,14803,9532,14729,9218,14645,8742,14556,8381,14461,8020,14365,7603,15273,10603,15272,10607,15267,10619,15256,10631,15231,10614,15182,10535,15118,10389,15042,10167,14963,9787,14883,9447,14800,9115,14710,8665,14615,8318,14514,7911,14411,7507,14279,7198,15314,9675,15313,9683,15309,9712,15298,9759,15277,9797,15229,9773,15166,9668,15084,9487,14995,9274,14898,8910,14800,8539,14697,8234,14590,7790,14479,7409,14367,7067,14178,6621,15337,8619,15337,8631,15333,8677,15325,8769,15305,8871,15264,8940,15202,8909,15119,8775,15022,8565,14916,8328,14804,8009,14688,7614,14569,7287,14448,6888,14321,6483,14088,6171,15350,7402,15350,7419,15347,7480,15340,7613,15322,7804,15287,7973,15229,8057,15148,8012,15046,7846,14933,7611,14810,7357,14682,7069,14552,6656,14421,6316,14251,5948,14007,5528,15356,5942,15356,5977,15353,6119,15348,6294,15332,6551,15302,6824,15249,7044,15171,7122,15070,7050,14949,6861,14818,6611,14679,6349,14538,6067,14398,5651,14189,5311,13935,4958,15359,4123,15359,4153,15356,4296,15353,4646,15338,5160,15311,5508,15263,5829,15188,6042,15088,6094,14966,6001,14826,5796,14678,5543,14527,5287,14377,4985,14133,4586,13869,4257,15360,1563,15360,1642,15358,2076,15354,2636,15341,3350,15317,4019,15273,4429,15203,4732,15105,4911,14981,4932,14836,4818,14679,4621,14517,4386,14359,4156,14083,3795,13808,3437,15360,122,15360,137,15358,285,15355,636,15344,1274,15322,2177,15281,2765,15215,3223,15120,3451,14995,3569,14846,3567,14681,3466,14511,3305,14344,3121,14037,2800,13753,2467,15360,0,15360,1,15359,21,15355,89,15346,253,15325,479,15287,796,15225,1148,15133,1492,15008,1749,14856,1882,14685,1886,14506,1783,14324,1608,13996,1398,13702,1183]),ar=null;function yU(){return ar===null&&(ar=new Sl(gU,16,16,yo,zi),ar.name="DFG_LUT",ar.minFilter=Fn,ar.magFilter=Fn,ar.wrapS=nr,ar.wrapT=nr,ar.generateMipmaps=!1,ar.needsUpdate=!0),ar}var pp=class{constructor(e={}){let{canvas:t=_w(),context:i=null,depth:r=!0,stencil:o=!1,alpha:s=!1,antialias:a=!1,premultipliedAlpha:c=!0,preserveDrawingBuffer:l=!1,powerPreference:u="default",failIfMajorPerformanceCaveat:d=!1,reversedDepthBuffer:f=!1,outputBufferType:h=Xn}=e;this.isWebGLRenderer=!0;let g;if(i!==null){if(typeof WebGLRenderingContext<"u"&&i instanceof WebGLRenderingContext)throw new Error("THREE.WebGLRenderer: WebGL 1 is not supported since r163.");g=i.getContextAttributes().alpha}else g=s;let _=h,p=new Set([Lh,Oh,Ph]),m=new Set([Xn,Vi,ja,hs,Rh,Dh]),S=new Uint32Array(4),I=new Int32Array(4),w={textures:[],min:[],max:[],resolution:[]},A=null,C=null,y=[],E=[],k=null;this.domElement=t,this.debug={checkShaderErrors:!0,diagnostics:{keywords:!1},onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this.toneMapping=sr,this.toneMappingExposure=1,this.transmissionResolutionScale=1;let P=this,L=!1,U=null,$=null,N=null,j=null;this._outputColorSpace=an;let Z=0,G=0,se=null,q=-1,T=null,b=new Lt,ee=new Lt,le=null,H=new Ye(0),te=0,ie=t.width,re=t.height,ne=1,be=null,$e=null,xe=new Lt(0,0,ie,re),Le=new Lt(0,0,ie,re),ze=!1,we=new lo,ft=new uh,ht=!1,It=!1,ut=new wt,en=new F,St=new Lt,Un={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0},Bn=!1;function Hn(){return se===null?ne:1}let O=i;function Vn(x,D){return t.getContext(x,D)}let Tt,At,_e,Ut,Pe,Ue,M,v,V,ae,Q,de,ye,X,K,pe,R,J,Y,me,ue,fe,De;try{let x={alpha:!0,depth:r,stencil:o,antialias:a,premultipliedAlpha:c,preserveDrawingBuffer:l,powerPreference:u,failIfMajorPerformanceCaveat:d};if("setAttribute"in t&&t.setAttribute("data-engine",`three.js r${"187"}`),t.addEventListener("webglcontextlost",Oe,!1),t.addEventListener("webglcontextrestored",Xe,!1),t.addEventListener("webglcontextcreationerror",Se,!1),O===null){let D="webgl2";if(O=Vn(D,x),O===null)throw Vn(D)?new Error("THREE.WebGLRenderer: Error creating WebGL context with your selected attributes."):new Error("THREE.WebGLRenderer: Error creating WebGL context.")}Ze()}catch(x){throw t.removeEventListener("webglcontextlost",Oe,!1),t.removeEventListener("webglcontextrestored",Xe,!1),t.removeEventListener("webglcontextcreationerror",Se,!1),He("WebGLRenderer: "+x.message),x}function Ze(){Tt=new I2(O),Tt.init(),ue=new uU(O,Tt),At=new y2(O,Tt,e,ue),_e=new cU(O,Tt),At.reversedDepthBuffer&&f&&_e.buffers.depth.setReversed(!0),$=O.createFramebuffer(),N=O.createFramebuffer(),j=O.createFramebuffer(),Ut=new D2(O),Pe=new Yk,Ue=new lU(O,Tt,_e,Pe,At,ue,Ut),M=new C2(P),v=new PO(O),fe=new m2(O,v),V=new A2(O,v,Ut,fe),ae=new P2(O,V,v,fe,Ut),J=new N2(O,At,Ue),K=new v2(Pe),Q=new qk(P,M,Tt,At,fe,K),de=new pU(P,Pe),ye=new Zk,X=new nU(Tt),R=new p2(P,M,_e,ae,g,c),pe=new aU(P,ae,At),De=new mU(O,Ut,At,_e),Y=new g2(O,Tt,Ut),me=new R2(O,Tt,Ut),Ut.programs=Q.programs,P.capabilities=At,P.extensions=Tt,P.properties=Pe,P.renderLists=ye,P.shadowMap=pe,P.state=_e,P.info=Ut}_!==Xn&&(k=new L2(_,t.width,t.height,a,r,o));let ce=new S0(P,O);this.xr=ce,this.getContext=function(){return O},this.getContextAttributes=function(){return O.getContextAttributes()},this.forceContextLoss=function(){let x=Tt.get("WEBGL_lose_context");x&&x.loseContext()},this.forceContextRestore=function(){let x=Tt.get("WEBGL_lose_context");x&&x.restoreContext()},this.getPixelRatio=function(){return ne},this.setPixelRatio=function(x){x!==void 0&&(ne=x,this.setSize(ie,re,!1))},this.getSize=function(x){return x.set(ie,re)},this.setSize=function(x,D,W=!0){if(ce.isPresenting){ke("WebGLRenderer: Can't change size while VR device is presenting.");return}ie=x,re=D,t.width=Math.floor(x*ne),t.height=Math.floor(D*ne),W===!0&&(t.style.width=x+"px",t.style.height=D+"px"),k!==null&&k.setSize(t.width,t.height),this.setViewport(0,0,x,D)},this.getDrawingBufferSize=function(x){return x.set(ie*ne,re*ne).floor()},this.setDrawingBufferSize=function(x,D,W){ie=x,re=D,ne=W,t.width=Math.floor(x*W),t.height=Math.floor(D*W),this.setViewport(0,0,x,D)},this.setEffects=function(x){if(_===Xn){He("WebGLRenderer: setEffects() requires outputBufferType set to HalfFloatType or FloatType.");return}if(x){for(let D=0;D<x.length;D++)if(x[D].isOutputPass===!0){ke("WebGLRenderer: OutputPass is not needed in setEffects(). Tone mapping and color space conversion are applied automatically.");break}}k.setEffects(x||[])},this.getCurrentViewport=function(x){return x.copy(b)},this.getViewport=function(x){return x.copy(xe)},this.setViewport=function(x,D,W,B){x.isVector4?xe.set(x.x,x.y,x.z,x.w):xe.set(x,D,W,B),_e.viewport(b.copy(xe).multiplyScalar(Hn()).round())},this.getScissor=function(x){return x.copy(Le)},this.setScissor=function(x,D,W,B){x.isVector4?Le.set(x.x,x.y,x.z,x.w):Le.set(x,D,W,B),_e.scissor(ee.copy(Le).multiplyScalar(Hn()).round())},this.getScissorTest=function(){return ze},this.setScissorTest=function(x){_e.setScissorTest(ze=x)},this.setOpaqueSort=function(x){be=x},this.setTransparentSort=function(x){$e=x},this.getClearColor=function(x){return x.copy(R.getClearColor())},this.setClearColor=function(){R.setClearColor(...arguments)},this.getClearAlpha=function(){return R.getClearAlpha()},this.setClearAlpha=function(){R.setClearAlpha(...arguments)},this.clear=function(x=!0,D=!0,W=!0){let B=0;if(x){let z=!1;if(se!==null){let ve=se.texture.format;z=p.has(ve)}if(z){let ve=se.texture.type,Te=m.has(ve),ge=R.getClearColor(),Me=R.getClearAlpha(),Ae=ge.r,Ge=ge.g,nt=ge.b;Te?(S[0]=Ae,S[1]=Ge,S[2]=nt,S[3]=Me,O.clearBufferuiv(O.COLOR,0,S)):(I[0]=Ae,I[1]=Ge,I[2]=nt,I[3]=Me,O.clearBufferiv(O.COLOR,0,I))}else B|=O.COLOR_BUFFER_BIT}D&&(B|=O.DEPTH_BUFFER_BIT,this.state.buffers.depth.setMask(!0)),W&&(B|=O.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),B!==0&&O.clear(B)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.setNodesHandler=function(x){x.setRenderer(this),U=x},this.dispose=function(){t.removeEventListener("webglcontextlost",Oe,!1),t.removeEventListener("webglcontextrestored",Xe,!1),t.removeEventListener("webglcontextcreationerror",Se,!1),R.dispose(),ye.dispose(),X.dispose(),Ue.dispose(),Pe.dispose(),M.dispose(),ae.dispose(),V.dispose(),fe.dispose(),De.dispose(),Q.dispose(),ce.dispose(),ce.removeEventListener("sessionstart",D0),ce.removeEventListener("sessionend",N0),Mo.stop()};function Oe(x){x.preventDefault(),i0("WebGLRenderer: Context Lost."),L=!0}function Xe(){i0("WebGLRenderer: Context Restored."),L=!1;let x=Ut.autoReset,D=pe.enabled,W=pe.autoUpdate,B=pe.needsUpdate,z=pe.type;Ze(),Ut.autoReset=x,pe.enabled=D,pe.autoUpdate=W,pe.needsUpdate=B,pe.type=z}function Se(x){He("WebGLRenderer: A WebGL context could not be created. Reason: ",x.statusMessage)}function Et(x){let D=x.target;D.removeEventListener("dispose",Et),tn(D)}function tn(x){kr(x),Pe.remove(x)}function kr(x){let D=Pe.get(x).programs;D!==void 0&&(D.forEach(function(W){Q.releaseProgram(W)}),x.isShaderMaterial&&Q.releaseShaderCache(x))}this.renderBufferDirect=function(x,D,W,B,z,ve){D===null&&(D=Un);let Te=z.isMesh&&z.matrixWorld.determinantAffine()<0,ge=GT(x,D,W,B,z);_e.setMaterial(B,Te);let Me=W.index,Ae=1;if(B.wireframe===!0){if(Me=V.getWireframeAttribute(W),Me===void 0)return;Ae=2}let Ge=W.drawRange,nt=W.attributes.position,Ce=Ge.start*Ae,it=(Ge.start+Ge.count)*Ae;ve!==null&&(Ce=Math.max(Ce,ve.start*Ae),it=Math.min(it,(ve.start+ve.count)*Ae)),Me!==null?(Ce=Math.max(Ce,0),it=Math.min(it,Me.count)):nt!=null&&(Ce=Math.max(Ce,0),it=Math.min(it,nt.count));let Gt=it-Ce;if(Gt<0||Gt===1/0)return;fe.setup(z,B,ge,W,Me);let Rt,Ct=Y;if(Me!==null&&(Rt=v.get(Me),Ct=me,Ct.setIndex(Rt)),z.isMesh)B.wireframe===!0?(_e.setLineWidth(B.wireframeLinewidth*Hn()),Ct.setMode(O.LINES)):Ct.setMode(O.TRIANGLES);else if(z.isLine){let Sn=B.linewidth;Sn===void 0&&(Sn=1),_e.setLineWidth(Sn*Hn()),z.isLineSegments?Ct.setMode(O.LINES):z.isLineLoop?Ct.setMode(O.LINE_LOOP):Ct.setMode(O.LINE_STRIP)}else z.isPoints?Ct.setMode(O.POINTS):z.isSprite&&Ct.setMode(O.TRIANGLES);if(z.isBatchedMesh)if(Tt.get("WEBGL_multi_draw"))Ct.renderMultiDraw(z._multiDrawStarts,z._multiDrawCounts,z._multiDrawCount);else{let Sn=z._multiDrawStarts,Ie=z._multiDrawCounts,Rn=z._multiDrawCount,pt=Me?v.get(Me).bytesPerElement:1,bo=Pe.get(B).currentProgram.getUniforms();for(let En=0;En<Rn;En++)bo.setValue(O,"_gl_DrawID",En),Ct.render(Sn[En]/pt,Ie[En])}else if(z.isInstancedMesh)Ct.renderInstances(Ce,Gt,z.count);else if(W.isInstancedBufferGeometry){let Sn=W._maxInstanceCount!==void 0?W._maxInstanceCount:1/0,Ie=Math.min(W.instanceCount,Sn);Ct.renderInstances(Ce,Gt,Ie)}else Ct.render(Ce,Gt)};function R0(x,D,W,B){U!==null&&x.isNodeMaterial&&U.setObject(B,x),ht===!0&&K.setState(x,W,!1),x.transparent===!0&&x.side===si&&x.forceSinglePass===!1?(x.side=xn,x.needsUpdate=!0,Ka(x,D,B),x.side=go,x.needsUpdate=!0,Ka(x,D,B),x.side=si):Ka(x,D,B)}this.compile=function(x,D,W=null){W===null&&(W=x),U!==null&&U.renderStart(x,D,W),C=X.get(W),C.init(D),E.push(C),W.traverseVisible(function(z){z.isLight&&z.layers.test(D.layers)&&(C.pushLight(z),z.castShadow&&C.pushShadow(z))}),x!==W&&x.traverseVisible(function(z){z.isLight&&z.layers.test(D.layers)&&(C.pushLight(z),z.castShadow&&C.pushShadow(z))}),C.setupLights(),U!==null&&U.updateLights(C.state.lightsArray),It=this.localClippingEnabled,ht=K.init(this.clippingPlanes,It),ht===!0&&K.setGlobalState(this.clippingPlanes,D),U!==null&&pe.render(C.state.shadowsArray,W,D);let B=new Set;return x.traverse(function(z){if(!(z.isMesh||z.isPoints||z.isLine||z.isSprite))return;let ve=z.material;if(ve)if(Array.isArray(ve))for(let Te=0;Te<ve.length;Te++){let ge=ve[Te];R0(ge,W,D,z),B.add(ge)}else R0(ve,W,D,z),B.add(ve)}),C=E.pop(),U!==null&&U.renderEnd(),B},this.compileAsync=function(x,D,W=null){let B=this.compile(x,D,W);return new Promise(z=>{function ve(){if(B.forEach(function(Te){let Me=Pe.get(Te).currentProgram;(Me===void 0||Me.isReady())&&B.delete(Te)}),B.size===0){z(x);return}setTimeout(ve,10)}Tt.get("KHR_parallel_shader_compile")!==null?ve():setTimeout(ve,10)})};let wp=null;function VT(x){wp&&wp(x)}function D0(){Mo.stop()}function N0(){Mo.start()}let Mo=new Zw;Mo.setAnimationLoop(VT),typeof self<"u"&&Mo.setContext(self),this.setAnimationLoop=function(x){wp=x,ce.setAnimationLoop(x),x===null?Mo.stop():Mo.start()},ce.addEventListener("sessionstart",D0),ce.addEventListener("sessionend",N0),this.render=function(x,D){if(D!==void 0&&D.isCamera!==!0){He("WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(L===!0)return;U!==null&&U.renderStart(x,D);let W=ce.enabled===!0&&ce.isPresenting===!0,B=k!==null&&(se===null||W)&&k.begin(P,se);if(x.matrixWorldAutoUpdate===!0&&x.updateMatrixWorld(),D.parent===null&&D.matrixWorldAutoUpdate===!0&&D.updateMatrixWorld(),ce.enabled===!0&&ce.isPresenting===!0&&(k===null||k.isCompositing()===!1)&&(ce.cameraAutoUpdate===!0&&ce.updateCamera(D),D=ce.getCamera()),x.isScene===!0&&x.onBeforeRender(P,x,D,se),C=X.get(x,E.length),C.init(D),C.state.textureUnits=Ue.getTextureUnits(),E.push(C),ut.multiplyMatrices(D.projectionMatrix,D.matrixWorldInverse),D.isArrayCamera?ft.setFromArrayCamera(D):we.setFromProjectionMatrix(ut,yi,D.reversedDepth),It=this.localClippingEnabled,ht=K.init(this.clippingPlanes,It),A=ye.get(x,y.length),A.init(),y.push(A),this.info.render.frame++,ce.enabled===!0&&ce.isPresenting===!0){let Te=P.xr.getDepthSensingMesh();Te!==null&&Tp(Te,D,-1/0,P.sortObjects)}Tp(x,D,0,P.sortObjects),A.finish(),U!==null&&U.updateLights(C.state.lightsArray),P.sortObjects===!0&&A.sort(be,$e),Bn=ce.enabled===!1||ce.isPresenting===!1||ce.hasDepthSensing()===!1,Bn&&R.addToRenderList(A,x),this.info.autoReset===!0&&this.info.reset(),ht===!0&&K.beginShadows();let z=C.state.shadowsArray;if(pe.render(z,x,D),ht===!0&&K.endShadows(),(B&&k.hasRenderPass())===!1){let Te=A.opaque,ge=A.transmissive;if(C.setupLights(),D.isArrayCamera){let Me=D.cameras;if(ge.length>0)for(let Ae=0,Ge=Me.length;Ae<Ge;Ae++){let nt=Me[Ae];O0(Te,ge,x,nt)}Bn&&R.render(x);for(let Ae=0,Ge=Me.length;Ae<Ge;Ae++){let nt=Me[Ae];P0(A,x,nt,nt.viewport)}}else ge.length>0&&O0(Te,ge,x,D),Bn&&R.render(x),P0(A,x,D)}se!==null&&G===0&&(Ue.updateMultisampleRenderTarget(se),Ue.updateRenderTargetMipmap(se)),B&&k.end(P),x.isScene===!0&&x.onAfterRender(P,x,D),fe.resetDefaultState(),q=-1,T=null,E.pop(),E.length>0?(C=E[E.length-1],Ue.setTextureUnits(C.state.textureUnits),ht===!0&&K.setGlobalState(P.clippingPlanes,C.state.camera)):C=null,y.pop(),y.length>0?A=y[y.length-1]:A=null,U!==null&&U.renderEnd()};function Tp(x,D,W,B){if(x.visible===!1)return;if(x.layers.test(D.layers)){if(x.isGroup)W=x.renderOrder;else if(x.isLOD)x.autoUpdate===!0&&x.update(D);else if(x.isLight)C.pushLight(x),x.castShadow&&C.pushShadow(x);else if(x.isSprite){let Te=D.isArrayCamera?ft:we;if(!x.frustumCulled||x.intersectsFrustum(Te)){B&&St.setFromMatrixPosition(x.matrixWorld).applyMatrix4(ut);let ge=ae.update(x),Me=x.material;Me.visible&&A.push(x,ge,Me,W,St.z,null,D)}}else if(x.isMesh||x.isLine||x.isPoints){let Te=D.isArrayCamera?ft:we;if(!x.frustumCulled||x.intersectsFrustum(Te)){let ge=ae.update(x),Me=x.material;if(B&&(x.boundingSphere!==void 0?(x.boundingSphere===null&&x.computeBoundingSphere(),St.copy(x.boundingSphere.center)):(ge.boundingSphere===null&&ge.computeBoundingSphere(),St.copy(ge.boundingSphere.center)),St.applyMatrix4(x.matrixWorld).applyMatrix4(ut)),Array.isArray(Me)){let Ae=ge.groups;for(let Ge=0,nt=Ae.length;Ge<nt;Ge++){let Ce=Ae[Ge],it=Me[Ce.materialIndex];it&&it.visible&&A.push(x,ge,it,W,St.z,Ce,D)}}else Me.visible&&A.push(x,ge,Me,W,St.z,null,D)}}}let ve=x.children;for(let Te=0,ge=ve.length;Te<ge;Te++)Tp(ve[Te],D,W,B)}function P0(x,D,W,B){let{opaque:z,transmissive:ve,transparent:Te}=x;C.setupLightsView(W),ht===!0&&K.setGlobalState(P.clippingPlanes,W),B&&_e.viewport(b.copy(B)),z.length>0&&Jl(z,D,W),ve.length>0&&Jl(ve,D,W),Te.length>0&&Jl(Te,D,W),_e.buffers.depth.setTest(!0),_e.buffers.depth.setMask(!0),_e.buffers.color.setMask(!0),_e.setPolygonOffset(!1)}function O0(x,D,W,B){if((W.isScene===!0?W.overrideMaterial:null)!==null)return;if(C.state.transmissionRenderTarget[B.id]===void 0){let Ce=Tt.has("EXT_color_buffer_half_float")||Tt.has("EXT_color_buffer_float");C.state.transmissionRenderTarget[B.id]=new ni(1,1,{generateMipmaps:!0,type:Ce?zi:Xn,minFilter:Or,samples:Math.max(4,At.samples),stencilBuffer:o,resolveDepthBuffer:!1,resolveStencilBuffer:!1,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,colorSpace:st.workingColorSpace})}let ve=C.state.transmissionRenderTarget[B.id],Te=B.viewport||b;ve.setSize(Te.z*P.transmissionResolutionScale,Te.w*P.transmissionResolutionScale);let ge=P.getRenderTarget(),Me=P.getActiveCubeFace(),Ae=P.getActiveMipmapLevel();P.setRenderTarget(ve),P.getClearColor(H),te=P.getClearAlpha(),te<1&&P.setClearColor(16777215,.5),P.clear(),Bn&&R.render(W);let Ge=P.toneMapping;P.toneMapping=sr;let nt=B.viewport;if(B.viewport!==void 0&&(B.viewport=void 0),C.setupLightsView(B),ht===!0&&K.setGlobalState(P.clippingPlanes,B),Jl(x,W,B),Ue.updateMultisampleRenderTarget(ve),Ue.updateRenderTargetMipmap(ve),Tt.has("WEBGL_multisampled_render_to_texture")===!1){let Ce=!1;for(let it=0,Gt=D.length;it<Gt;it++){let Rt=D[it],{object:Ct,geometry:Sn,material:Ie,group:Rn}=Rt;if(Ie.side===si&&Ct.layers.test(B.layers)){let pt=Ie.side;Ie.side=xn,Ie.needsUpdate=!0,L0(Ct,W,B,Sn,Ie,Rn),Ie.side=pt,Ie.needsUpdate=!0,Ce=!0}}Ce===!0&&(Ue.updateMultisampleRenderTarget(ve),Ue.updateRenderTargetMipmap(ve))}P.setRenderTarget(ge,Me,Ae),P.setClearColor(H,te),nt!==void 0&&(B.viewport=nt),P.toneMapping=Ge}function Jl(x,D,W){let B=D.isScene===!0?D.overrideMaterial:null;for(let z=0,ve=x.length;z<ve;z++){let Te=x[z],{object:ge,geometry:Me,group:Ae}=Te,Ge=Te.material;Ge.allowOverride===!0&&B!==null&&(Ge=B),ge.layers.test(W.layers)&&L0(ge,D,W,Me,Ge,Ae)}}function L0(x,D,W,B,z,ve){U!==null&&z.isNodeMaterial&&U.setObject(x,z),x.onBeforeRender(P,D,W,B,z,ve),x.modelViewMatrix.multiplyMatrices(W.matrixWorldInverse,x.matrixWorld),x.normalMatrix.getNormalMatrix(x.modelViewMatrix),z.onBeforeRender(P,D,W,B,x,ve),z.transparent===!0&&z.side===si&&z.forceSinglePass===!1?(z.side=xn,z.needsUpdate=!0,P.renderBufferDirect(W,D,B,z,x,ve),z.side=go,z.needsUpdate=!0,P.renderBufferDirect(W,D,B,z,x,ve),z.side=si):P.renderBufferDirect(W,D,B,z,x,ve),x.onAfterRender(P,D,W,B,z,ve)}function F0(x){let D=0;for(let W of x)W.texture!==null&&D++;return D}function Ka(x,D,W){D.isScene!==!0&&(D=Un);let B=Pe.get(x),z=C.state.lights,ve=C.state.shadowsArray,Te=z.state.version,ge=Q.getParameters(x,z.state,ve,D,W,C.state.lightProbeGridArray),Me=Q.getProgramCacheKey(ge),Ae=B.programs;B.environment=x.isMeshStandardMaterial||x.isMeshLambertMaterial||x.isMeshPhongMaterial?D.environment:null,B.fog=D.fog;let Ge=x.isMeshStandardMaterial||x.isMeshLambertMaterial&&!x.envMap||x.isMeshPhongMaterial&&!x.envMap;B.envMap=M.get(x.envMap||B.environment,Ge),B.envMapRotation=B.environment!==null&&x.envMap===null?D.environmentRotation:x.envMapRotation,Ae===void 0&&(x.addEventListener("dispose",Et),Ae=new Map,B.programs=Ae,B.programVariants=new Map);let nt=Ae.get(Me);if(nt!==void 0){if(B.currentProgram===nt&&B.lightsStateVersion===Te)return U0(x,ge),nt}else ge.uniforms=Q.getUniforms(x),U!==null&&x.isNodeMaterial&&U.build(x,W,ge),x.onBeforeCompile(ge,P),nt=Q.acquireProgram(ge,Me),Ae.set(Me,nt),B.uniforms=ge.uniforms;let Ce=B.uniforms;return(!x.isShaderMaterial&&!x.isRawShaderMaterial||x.clipping===!0)&&(Ce.clippingPlanes=K.uniform),U0(x,ge),B.needsLights=WT(x),B.lightsStateVersion=Te,B.needsLights&&(Ce.ambientLightColor.value=z.state.ambient,Ce.lightProbe.value=z.state.probe,Ce.sunLights.value=z.state.sun,Ce.sunLightShadows.value=z.state.sunShadow,Ce.directionalLights.value=z.state.directional,Ce.directionalLightShadows.value=z.state.directionalShadow,Ce.spotLights.value=z.state.spot,Ce.spotLightShadows.value=z.state.spotShadow,Ce.rectAreaLights.value=z.state.rectArea,Ce.ltc_1.value=z.state.rectAreaLTC1,Ce.ltc_2.value=z.state.rectAreaLTC2,Ce.pointLights.value=z.state.point,Ce.pointLightShadows.value=z.state.pointShadow,Ce.hemisphereLights.value=z.state.hemi,Ce.sunShadowMatrix.value=z.state.sunShadowMatrix,Ce.sunShadowCascade.value=z.state.sunShadowCascade,Ce.directionalShadowMatrix.value=z.state.directionalShadowMatrix,Ce.spotLightMatrix.value=z.state.spotLightMatrix,Ce.spotLightMap.value=z.state.spotLightMap,Ce.pointShadowMatrix.value=z.state.pointShadowMatrix),B.numLightProbeGrids=F0(C.state.lightProbeGridArray),B.currentProgram=nt,B.uniformsList=null,nt}function zT(x,D,W,B,z){let ve=Pe.get(x),Te=ve.currentProgram.id+","+B+","+z,ge=ve.programVariants.get(Te);return ge===void 0?(ge=Ka(x,D,W),ve.programVariants.set(Te,ge)):(ve.currentProgram=ge,ve.uniformsList=null,ve.outputColorSpace=B,ve.toneMapping=z),ge}function k0(x){if(x.uniformsList===null){let D=x.currentProgram.getUniforms();x.uniformsList=$a.seqWithValue(D.seq,x.uniforms)}return x.uniformsList}function U0(x,D){let W=Pe.get(x);W.outputColorSpace=D.outputColorSpace,W.batching=D.batching,W.batchingColor=D.batchingColor,W.instancing=D.instancing,W.instancingColor=D.instancingColor,W.instancingMorph=D.instancingMorph,W.skinning=D.skinning,W.morphTargets=D.morphTargets,W.morphNormals=D.morphNormals,W.morphColors=D.morphColors,W.morphTargetsCount=D.morphTargetsCount,W.numClippingPlanes=D.numClippingPlanes,W.numIntersection=D.numClipIntersection,W.vertexAlphas=D.vertexAlphas,W.vertexTangents=D.vertexTangents,W.toneMapping=D.toneMapping}function GT(x,D,W,B,z){D.isScene!==!0&&(D=Un),Ue.resetTextureUnits();let ve=D.fog,Te=B.isMeshStandardMaterial||B.isMeshLambertMaterial||B.isMeshPhongMaterial?D.environment:null,ge=se===null?P.outputColorSpace:se.isXRRenderTarget===!0?se.texture.colorSpace:st.workingColorSpace,Me=B.isMeshStandardMaterial||B.isMeshLambertMaterial&&!B.envMap||B.isMeshPhongMaterial&&!B.envMap,Ae=M.get(B.envMap||Te,Me),Ge=B.vertexColors===!0&&!!W.attributes.color&&W.attributes.color.itemSize===4,nt=!!W.attributes.tangent&&(!!B.normalMap||B.anisotropy>0),Ce=!!W.morphAttributes.position,it=!!W.morphAttributes.normal,Gt=!!W.morphAttributes.color,Rt=sr;B.toneMapped&&(se===null||se.isXRRenderTarget===!0)&&(Rt=P.toneMapping);let Ct=W.morphAttributes.position||W.morphAttributes.normal||W.morphAttributes.color,Sn=Ct!==void 0?Ct.length:0,Ie=Pe.get(B),Rn=C.state.lights;if(ht===!0&&(It===!0||x!==T)){let Ft=x===T&&B.id===q;K.setState(B,x,Ft)}let pt=!1,bo=!1;B.version===Ie.__version?Ie.needsLights&&Ie.lightsStateVersion!==Rn.state.version||z.isBatchedMesh&&Ie.batching===!1||!z.isBatchedMesh&&Ie.batching===!0||z.isBatchedMesh&&Ie.batchingColor===!0&&z._colorsTexture===null||z.isBatchedMesh&&Ie.batchingColor===!1&&z._colorsTexture!==null||z.isInstancedMesh&&Ie.instancing===!1||!z.isInstancedMesh&&Ie.instancing===!0||z.isSkinnedMesh&&Ie.skinning===!1||!z.isSkinnedMesh&&Ie.skinning===!0||z.isInstancedMesh&&Ie.instancingColor===!0&&z.instanceColor===null||z.isInstancedMesh&&Ie.instancingColor===!1&&z.instanceColor!==null||z.isInstancedMesh&&Ie.instancingMorph===!0&&z.morphTexture===null||z.isInstancedMesh&&Ie.instancingMorph===!1&&z.morphTexture!==null||Ie.envMap!==Ae||B.fog===!0&&Ie.fog!==ve||Ie.numClippingPlanes!==void 0&&(Ie.numClippingPlanes!==K.numPlanes||Ie.numIntersection!==K.numIntersection)||Ie.vertexAlphas!==Ge||Ie.vertexTangents!==nt||Ie.morphTargets!==Ce||Ie.morphNormals!==it||Ie.morphColors!==Gt||Ie.morphTargetsCount!==Sn||Ie.numLightProbeGrids!==F0(C.state.lightProbeGridArray)?pt=!0:(Ie.outputColorSpace!==ge||Ie.toneMapping!==Rt)&&(bo=!0):(pt=!0,Ie.__version=B.version);let En=Ie.currentProgram;(pt===!0||bo===!0)&&(En=bo===!0?zT(B,D,z,ge,Rt):Ka(B,D,z),U&&B.isNodeMaterial&&U.onUpdateProgram(B,En,Ie));let Ql=!1,Ur=!1,wo=!1,dt=En.getUniforms(),un=Ie.uniforms;if(_e.useProgram(En.program)&&(Ql=!0,Ur=!0,wo=!0),B.id!==q&&(q=B.id,Ur=!0),Ql||T!==x){_e.buffers.depth.getReversed()&&x.reversedDepth!==!0&&(x._reversedDepth=!0,x.updateProjectionMatrix()),dt.setValue(O,"projectionMatrix",x.projectionMatrix),dt.setValue(O,"viewMatrix",x.matrixWorldInverse);let nn=dt.map.cameraPosition;nn!==void 0&&nn.setValue(O,en.setFromMatrixPosition(x.matrixWorld)),At.logarithmicDepthBuffer&&dt.setValue(O,"logDepthBufFC",2/(Math.log(x.far+1)/Math.LN2)),(B.isMeshPhongMaterial||B.isMeshToonMaterial||B.isMeshLambertMaterial||B.isMeshBasicMaterial||B.isMeshStandardMaterial||B.isShaderMaterial)&&dt.setValue(O,"isOrthographic",x.isOrthographicCamera===!0),T!==x&&(T=x,Ur=!0,wo=!0)}if(Ie.needsLights&&(Rn.state.sunShadowMap.length>0&&dt.setValue(O,"sunShadowMap",Rn.state.sunShadowMap,Ue),Rn.state.directionalShadowMap.length>0&&dt.setValue(O,"directionalShadowMap",Rn.state.directionalShadowMap,Ue),Rn.state.spotShadowMap.length>0&&dt.setValue(O,"spotShadowMap",Rn.state.spotShadowMap,Ue),Rn.state.pointShadowMap.length>0&&dt.setValue(O,"pointShadowMap",Rn.state.pointShadowMap,Ue)),z.isSkinnedMesh){dt.setOptional(O,z,"bindMatrix"),dt.setOptional(O,z,"bindMatrixInverse");let Ft=z.skeleton;Ft&&(Ft.boneTexture===null&&Ft.computeBoneTexture(),dt.setValue(O,"boneTexture",Ft.boneTexture,Ue))}z.isBatchedMesh&&(dt.setOptional(O,z,"batchingTexture"),dt.setValue(O,"batchingTexture",z._matricesTexture,Ue),dt.setOptional(O,z,"batchingIdTexture"),dt.setValue(O,"batchingIdTexture",z._indirectTexture,Ue),dt.setOptional(O,z,"batchingColorTexture"),z._colorsTexture!==null&&dt.setValue(O,"batchingColorTexture",z._colorsTexture,Ue));let Ei=W.morphAttributes;if((Ei.position!==void 0||Ei.normal!==void 0||Ei.color!==void 0)&&J.update(z,W,En),(Ur||Ie.receiveShadow!==z.receiveShadow)&&(Ie.receiveShadow=z.receiveShadow,dt.setValue(O,"receiveShadow",z.receiveShadow)),(B.isMeshStandardMaterial||B.isMeshLambertMaterial||B.isMeshPhongMaterial)&&B.envMap===null&&D.environment!==null&&(un.envMapIntensity.value=D.environmentIntensity),un.dfgLUT!==void 0&&(un.dfgLUT.value=yU()),Ur){if(dt.setValue(O,"toneMappingExposure",P.toneMappingExposure),Ie.needsLights&&jT(un,wo),ve&&B.fog===!0&&de.refreshFogUniforms(un,ve),de.refreshMaterialUniforms(un,B,ne,re,C.state.transmissionRenderTarget[x.id]),Ie.needsLights&&Ie.numLightProbeGrids>0){let Ft=w,nn=0;for(let lr of C.state.lightProbeGridArray)lr.texture!==null&&(Ft.textures[nn]=lr.texture,Ft.min[nn]=lr.boundingBox.min,Ft.max[nn]=lr.boundingBox.max,Ft.resolution[nn]=lr.resolution,nn++);for(let lr in Ft)Ft[lr].length=nn;un.probesSH.value=Ft.textures,un.probesMin.value=Ft.min,un.probesMax.value=Ft.max,un.probesResolution.value=Ft.resolution}$a.upload(O,k0(Ie),un,Ue)}if(B.isShaderMaterial&&B.uniformsNeedUpdate===!0&&($a.upload(O,k0(Ie),un,Ue),B.uniformsNeedUpdate=!1),B.isSpriteMaterial&&dt.setValue(O,"center",z.center),dt.setValue(O,"modelViewMatrix",z.modelViewMatrix),dt.setValue(O,"normalMatrix",z.normalMatrix),dt.setValue(O,"modelMatrix",z.matrixWorld),B.uniformsGroups!==void 0){let Ft=B.uniformsGroups;for(let nn=0,lr=Ft.length;nn<lr;nn++){let H0=Ft[nn];De.update(H0,En),De.bind(H0,En)}}return En}function jT(x,D){x.ambientLightColor.needsUpdate=D,x.lightProbe.needsUpdate=D,x.sunLights.needsUpdate=D,x.sunLightShadows.needsUpdate=D,x.directionalLights.needsUpdate=D,x.directionalLightShadows.needsUpdate=D,x.pointLights.needsUpdate=D,x.pointLightShadows.needsUpdate=D,x.spotLights.needsUpdate=D,x.spotLightShadows.needsUpdate=D,x.rectAreaLights.needsUpdate=D,x.hemisphereLights.needsUpdate=D}function WT(x){return x.isMeshLambertMaterial||x.isMeshToonMaterial||x.isMeshPhongMaterial||x.isMeshStandardMaterial||x.isShadowMaterial||x.isShaderMaterial&&x.lights===!0}this.getActiveCubeFace=function(){return Z},this.getActiveMipmapLevel=function(){return G},this.getRenderTarget=function(){return se},this.setRenderTargetTextures=function(x,D,W){let B=Pe.get(x);B.__autoAllocateDepthBuffer=x.resolveDepthBuffer===!1,B.__autoAllocateDepthBuffer===!1&&(B.__useRenderToTexture=!1),Pe.get(x.texture).__webglTexture=D,Pe.get(x.depthTexture).__webglTexture=B.__autoAllocateDepthBuffer?void 0:W,B.__hasExternalTextures=!0},this.setRenderTargetFramebuffer=function(x,D){let W=Pe.get(x);W.__webglFramebuffer=D,W.__useDefaultFramebuffer=D===void 0},this.setRenderTarget=function(x,D=0,W=0){se=x,Z=D,G=W;let B=null,z=!1,ve=!1;if(x){let ge=Pe.get(x);if(ge.__useDefaultFramebuffer!==void 0){_e.bindFramebuffer(O.FRAMEBUFFER,ge.__webglFramebuffer),b.copy(x.viewport),ee.copy(x.scissor),le=x.scissorTest,_e.viewport(b),_e.scissor(ee),_e.setScissorTest(le),q=-1;return}else if(ge.__webglFramebuffer===void 0)Ue.setupRenderTarget(x);else if(ge.__hasExternalTextures)Ue.rebindTextures(x,Pe.get(x.texture).__webglTexture,Pe.get(x.depthTexture).__webglTexture);else if(x.depthBuffer){let Ge=x.depthTexture;if(ge.__boundDepthTexture!==Ge){if(Ge!==null&&Pe.has(Ge)&&(x.width!==Ge.image.width||x.height!==Ge.image.height))throw new Error("THREE.WebGLRenderer: Attached DepthTexture is initialized to the incorrect size.");Ue.setupDepthRenderbuffer(x)}}let Me=x.texture;(Me.isData3DTexture||Me.isDataArrayTexture||Me.isCompressedArrayTexture)&&(ve=!0);let Ae=Pe.get(x).__webglFramebuffer;x.isWebGLCubeRenderTarget?(Array.isArray(Ae[D])?B=Ae[D][W]:B=Ae[D],z=!0):x.samples>0&&Ue.useMultisampledRTT(x)===!1?B=Pe.get(x).__webglMultisampledFramebuffer:Array.isArray(Ae)?B=Ae[W]:B=Ae,b.copy(x.viewport),ee.copy(x.scissor),le=x.scissorTest}else b.copy(xe).multiplyScalar(ne).floor(),ee.copy(Le).multiplyScalar(ne).floor(),le=ze;if(W!==0&&(B=$),_e.bindFramebuffer(O.FRAMEBUFFER,B)&&_e.drawBuffers(x,B),_e.viewport(b),_e.scissor(ee),_e.setScissorTest(le),z){let ge=Pe.get(x.texture);O.framebufferTexture2D(O.FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_CUBE_MAP_POSITIVE_X+D,ge.__webglTexture,W)}else if(ve){let ge=D;for(let Me=0;Me<x.textures.length;Me++){let Ae=Pe.get(x.textures[Me]);O.framebufferTextureLayer(O.FRAMEBUFFER,O.COLOR_ATTACHMENT0+Me,Ae.__webglTexture,W,ge)}}else if(x!==null&&W!==0){let ge=Pe.get(x.texture);O.framebufferTexture2D(O.FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_2D,ge.__webglTexture,W)}q=-1};function B0(x){let D=Pe.get(x);return(D.__readFormat!==x.format||D.__readType!==x.type)&&(D.__readFormat=x.format,D.__readType=x.type,D.__formatReadable=At.textureFormatReadable(x.format),D.__typeReadable=At.textureTypeReadable(x.type)),D}this.readRenderTargetPixels=function(x,D,W,B,z,ve,Te,ge=0){if(!(x&&x.isWebGLRenderTarget)){He("WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let Me=Pe.get(x).__webglFramebuffer;if(x.isWebGLCubeRenderTarget&&Te!==void 0&&(Me=Me[Te],Array.isArray(Me)&&(Me=Me[0])),Me){_e.bindFramebuffer(O.FRAMEBUFFER,Me);try{let Ae=x.textures[ge],Ge=Ae.format,nt=Ae.type;x.textures.length>1&&O.readBuffer(O.COLOR_ATTACHMENT0+ge);let Ce=B0(Ae);if(Ce.__formatReadable===!1){He("WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}if(Ce.__typeReadable===!1){He("WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}D>=0&&D<=x.width-B&&W>=0&&W<=x.height-z&&O.readPixels(D,W,B,z,ue.convert(Ge),ue.convert(nt),ve)}finally{let Ae=se!==null?Pe.get(se).__webglFramebuffer:null;_e.bindFramebuffer(O.FRAMEBUFFER,Ae)}}},this.readRenderTargetPixelsAsync=async function(x,D,W,B,z,ve,Te,ge=0){if(!(x&&x.isWebGLRenderTarget))throw new Error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");let Me=Pe.get(x).__webglFramebuffer;if(x.isWebGLCubeRenderTarget&&Te!==void 0&&(Me=Me[Te],Array.isArray(Me)&&(Me=Me[0])),Me)if(D>=0&&D<=x.width-B&&W>=0&&W<=x.height-z){_e.bindFramebuffer(O.FRAMEBUFFER,Me);let Ae=x.textures[ge],Ge=Ae.format,nt=Ae.type;x.textures.length>1&&O.readBuffer(O.COLOR_ATTACHMENT0+ge);let Ce=B0(Ae);if(Ce.__formatReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in RGBA or implementation defined format.");if(Ce.__typeReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in UnsignedByteType or implementation defined type.");let it=O.createBuffer();O.bindBuffer(O.PIXEL_PACK_BUFFER,it),O.bufferData(O.PIXEL_PACK_BUFFER,ve.byteLength,O.STREAM_READ),O.readPixels(D,W,B,z,ue.convert(Ge),ue.convert(nt),0),O.bindBuffer(O.PIXEL_PACK_BUFFER,null);let Gt=se!==null?Pe.get(se).__webglFramebuffer:null;_e.bindFramebuffer(O.FRAMEBUFFER,Gt);let Rt=O.fenceSync(O.SYNC_GPU_COMMANDS_COMPLETE,0);return O.flush(),await Sw(O,Rt,4),O.bindBuffer(O.PIXEL_PACK_BUFFER,it),O.getBufferSubData(O.PIXEL_PACK_BUFFER,0,ve),O.bindBuffer(O.PIXEL_PACK_BUFFER,null),O.deleteBuffer(it),O.deleteSync(Rt),ve}else throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: requested read bounds are out of range.")},this.copyFramebufferToTexture=function(x,D=null,W=0){let B=Math.pow(2,-W),z=Math.floor(x.image.width*B),ve=Math.floor(x.image.height*B),Te=D!==null?D.x:0,ge=D!==null?D.y:0;Ue.setTexture2D(x,0),O.copyTexSubImage2D(O.TEXTURE_2D,W,0,0,Te,ge,z,ve),_e.unbindTexture()},this.copyTextureToTexture=function(x,D,W=null,B=null,z=0,ve=0){let Te,ge,Me,Ae,Ge,nt,Ce,it,Gt,Rt=x.isCompressedTexture?x.mipmaps[ve]:x.image;if(W!==null)Te=W.max.x-W.min.x,ge=W.max.y-W.min.y,Me=W.isBox3?W.max.z-W.min.z:1,Ae=W.min.x,Ge=W.min.y,nt=W.isBox3?W.min.z:0;else{let dt=Math.pow(2,-z);Te=Math.floor(Rt.width*dt),ge=Math.floor(Rt.height*dt),x.isDataArrayTexture?Me=Rt.depth:x.isData3DTexture?Me=Math.floor(Rt.depth*dt):Me=1,Ae=0,Ge=0,nt=0}B!==null?(Ce=B.x,it=B.y,Gt=B.z):(Ce=0,it=0,Gt=0);let Ct=ue.convert(D.format),Sn=ue.convert(D.type),Ie;D.isData3DTexture?(Ue.setTexture3D(D,0),Ie=O.TEXTURE_3D):D.isDataArrayTexture||D.isCompressedArrayTexture?(Ue.setTexture2DArray(D,0),Ie=O.TEXTURE_2D_ARRAY):(Ue.setTexture2D(D,0),Ie=O.TEXTURE_2D),_e.activeTexture(O.TEXTURE0),_e.pixelStorei(O.UNPACK_FLIP_Y_WEBGL,D.flipY),_e.pixelStorei(O.UNPACK_PREMULTIPLY_ALPHA_WEBGL,D.premultiplyAlpha),_e.pixelStorei(O.UNPACK_ALIGNMENT,D.unpackAlignment);let Rn=_e.getParameter(O.UNPACK_ROW_LENGTH),pt=_e.getParameter(O.UNPACK_IMAGE_HEIGHT),bo=_e.getParameter(O.UNPACK_SKIP_PIXELS),En=_e.getParameter(O.UNPACK_SKIP_ROWS),Ql=_e.getParameter(O.UNPACK_SKIP_IMAGES);_e.pixelStorei(O.UNPACK_ROW_LENGTH,Rt.width),_e.pixelStorei(O.UNPACK_IMAGE_HEIGHT,Rt.height),_e.pixelStorei(O.UNPACK_SKIP_PIXELS,Ae),_e.pixelStorei(O.UNPACK_SKIP_ROWS,Ge),_e.pixelStorei(O.UNPACK_SKIP_IMAGES,nt);let Ur=x.isDataArrayTexture||x.isData3DTexture,wo=D.isDataArrayTexture||D.isData3DTexture;if(x.isDepthTexture){let dt=Pe.get(x),un=Pe.get(D),Ei=Pe.get(dt.__renderTarget),Ft=Pe.get(un.__renderTarget);_e.bindFramebuffer(O.READ_FRAMEBUFFER,Ei.__webglFramebuffer),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,Ft.__webglFramebuffer);for(let nn=0;nn<Me;nn++)Ur&&(O.framebufferTextureLayer(O.READ_FRAMEBUFFER,O.COLOR_ATTACHMENT0,Pe.get(x).__webglTexture,z,nt+nn),O.framebufferTextureLayer(O.DRAW_FRAMEBUFFER,O.COLOR_ATTACHMENT0,Pe.get(D).__webglTexture,ve,Gt+nn)),O.blitFramebuffer(Ae,Ge,Ae+Te,Ge+ge,Ce,it,Ce+Te,it+ge,O.DEPTH_BUFFER_BIT,O.NEAREST);_e.bindFramebuffer(O.READ_FRAMEBUFFER,null),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,null)}else if(z!==0||x.isRenderTargetTexture||Pe.has(x)){let dt=Pe.get(x),un=Pe.get(D);_e.bindFramebuffer(O.READ_FRAMEBUFFER,N),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,j);for(let Ei=0;Ei<Me;Ei++)Ur?O.framebufferTextureLayer(O.READ_FRAMEBUFFER,O.COLOR_ATTACHMENT0,dt.__webglTexture,z,nt+Ei):O.framebufferTexture2D(O.READ_FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_2D,dt.__webglTexture,z),wo?O.framebufferTextureLayer(O.DRAW_FRAMEBUFFER,O.COLOR_ATTACHMENT0,un.__webglTexture,ve,Gt+Ei):O.framebufferTexture2D(O.DRAW_FRAMEBUFFER,O.COLOR_ATTACHMENT0,O.TEXTURE_2D,un.__webglTexture,ve),z!==0?O.blitFramebuffer(Ae,Ge,Ae+Te,Ge+ge,Ce,it,Ce+Te,it+ge,O.COLOR_BUFFER_BIT,O.NEAREST):wo?O.copyTexSubImage3D(Ie,ve,Ce,it,Gt+Ei,Ae,Ge,Te,ge):O.copyTexSubImage2D(Ie,ve,Ce,it,Ae,Ge,Te,ge);_e.bindFramebuffer(O.READ_FRAMEBUFFER,null),_e.bindFramebuffer(O.DRAW_FRAMEBUFFER,null)}else wo?x.isDataTexture||x.isData3DTexture?O.texSubImage3D(Ie,ve,Ce,it,Gt,Te,ge,Me,Ct,Sn,Rt.data):D.isCompressedArrayTexture?O.compressedTexSubImage3D(Ie,ve,Ce,it,Gt,Te,ge,Me,Ct,Rt.data):O.texSubImage3D(Ie,ve,Ce,it,Gt,Te,ge,Me,Ct,Sn,Rt):x.isDataTexture?O.texSubImage2D(O.TEXTURE_2D,ve,Ce,it,Te,ge,Ct,Sn,Rt.data):x.isCompressedTexture?O.compressedTexSubImage2D(O.TEXTURE_2D,ve,Ce,it,Rt.width,Rt.height,Ct,Rt.data):O.texSubImage2D(O.TEXTURE_2D,ve,Ce,it,Te,ge,Ct,Sn,Rt);_e.pixelStorei(O.UNPACK_ROW_LENGTH,Rn),_e.pixelStorei(O.UNPACK_IMAGE_HEIGHT,pt),_e.pixelStorei(O.UNPACK_SKIP_PIXELS,bo),_e.pixelStorei(O.UNPACK_SKIP_ROWS,En),_e.pixelStorei(O.UNPACK_SKIP_IMAGES,Ql),ve===0&&D.generateMipmaps===!0&&D.mipmapsAutoUpdate===!0&&O.generateMipmap(Ie),_e.unbindTexture()},this.initRenderTarget=function(x){Pe.get(x).__webglFramebuffer===void 0&&Ue.setupRenderTarget(x)},this.initTexture=function(x){x.isCubeTexture?Ue.setTextureCube(x,0):x.isData3DTexture?Ue.setTexture3D(x,0):x.isDataArrayTexture||x.isCompressedArrayTexture?Ue.setTexture2DArray(x,0):Ue.setTexture2D(x,0),_e.unbindTexture()},this.resetState=function(){Z=0,G=0,se=null,_e.reset(),fe.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return yi}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(e){this._outputColorSpace=e;let t=this.getContext();t.drawingBufferColorSpace=st._getDrawingBufferColorSpace(e),t.unpackColorSpace=st._getUnpackColorSpace()}};var Yl=new F;function Si(n,e,t,i,r,o){let s=2*Math.PI*r/4,a=Math.max(o-2*r,0),c=Math.PI/4;Yl.copy(e),Yl[i]=0,Yl.normalize();let l=.5*s/(s+a),u=1-Yl.angleTo(n)/c;return Math.sign(Yl[t])===1?u*l:a/(s+a)+l+l*(1-u)}var vo=class n extends qn{constructor(e=1,t=1,i=1,r=2,o=.1){let s=r*2+1;if(o=Math.min(e/2,t/2,i/2,o),super(1,1,1,s,s,s),this.type="RoundedBoxGeometry",this.parameters={width:e,height:t,depth:i,segments:r,radius:o},s===1)return;let a=this.toNonIndexed();this.index=null,this.attributes.position=a.attributes.position,this.attributes.normal=a.attributes.normal,this.attributes.uv=a.attributes.uv;let c=new F,l=new F,u=new F(e,t,i).divideScalar(2).subScalar(o),d=this.attributes.position.array,f=this.attributes.normal.array,h=this.attributes.uv.array,g=d.length/6,_=new F,p=.5/s;for(let m=0,S=0;m<d.length;m+=3,S+=2)switch(c.fromArray(d,m),l.copy(c),l.x-=Math.sign(l.x)*p,l.y-=Math.sign(l.y)*p,l.z-=Math.sign(l.z)*p,l.normalize(),d[m+0]=u.x*Math.sign(c.x)+l.x*o,d[m+1]=u.y*Math.sign(c.y)+l.y*o,d[m+2]=u.z*Math.sign(c.z)+l.z*o,f[m+0]=l.x,f[m+1]=l.y,f[m+2]=l.z,Math.floor(m/g)){case 0:_.set(1,0,0),h[S+0]=Si(_,l,"z","y",o,i),h[S+1]=1-Si(_,l,"y","z",o,t);break;case 1:_.set(-1,0,0),h[S+0]=1-Si(_,l,"z","y",o,i),h[S+1]=1-Si(_,l,"y","z",o,t);break;case 2:_.set(0,1,0),h[S+0]=1-Si(_,l,"x","z",o,e),h[S+1]=Si(_,l,"z","x",o,i);break;case 3:_.set(0,-1,0),h[S+0]=1-Si(_,l,"x","z",o,e),h[S+1]=1-Si(_,l,"z","x",o,i);break;case 4:_.set(0,0,1),h[S+0]=1-Si(_,l,"x","y",o,e),h[S+1]=1-Si(_,l,"y","x",o,t);break;case 5:_.set(0,0,-1),h[S+0]=Si(_,l,"x","y",o,e),h[S+1]=1-Si(_,l,"y","x",o,t);break}}static fromJSON(e){return new n(e.width,e.height,e.depth,e.segments,e.radius)}};var yp=class extends as{constructor(){super(),this.name="RoomEnvironment",this.position.y=-3.5;let e=new qn;e.deleteAttribute("uv");let t=new ri({side:xn}),i=new ri,r=new mo(16777215,900,28,2);r.position.set(.418,16.199,.3),this.add(r);let o=new lt(e,t);o.position.set(-.757,13.219,.717),o.scale.set(31.713,28.305,28.591),this.add(o);let s=new co(e,i,6),a=new zt;a.position.set(-10.906,2.009,1.846),a.rotation.set(0,-.195,0),a.scale.set(2.328,7.905,4.651),a.updateMatrix(),s.setMatrixAt(0,a.matrix),a.position.set(-5.607,-.754,-.758),a.rotation.set(0,.994,0),a.scale.set(1.97,1.534,3.955),a.updateMatrix(),s.setMatrixAt(1,a.matrix),a.position.set(6.167,.857,7.803),a.rotation.set(0,.561,0),a.scale.set(3.927,6.285,3.687),a.updateMatrix(),s.setMatrixAt(2,a.matrix),a.position.set(-2.017,.018,6.124),a.rotation.set(0,.333,0),a.scale.set(2.002,4.566,2.064),a.updateMatrix(),s.setMatrixAt(3,a.matrix),a.position.set(2.291,-.756,-2.621),a.rotation.set(0,-.286,0),a.scale.set(1.546,1.552,1.496),a.updateMatrix(),s.setMatrixAt(4,a.matrix),a.position.set(-2.193,-.369,-5.547),a.rotation.set(0,.516,0),a.scale.set(3.875,3.487,2.986),a.updateMatrix(),s.setMatrixAt(5,a.matrix),this.add(s);let c=new lt(e,Xa(50));c.position.set(-16.116,14.37,8.208),c.scale.set(.1,2.428,2.739),this.add(c);let l=new lt(e,Xa(50));l.position.set(-16.109,18.021,-8.207),l.scale.set(.1,2.425,2.751),this.add(l);let u=new lt(e,Xa(17));u.position.set(14.904,12.198,-1.832),u.scale.set(.15,4.265,6.331),this.add(u);let d=new lt(e,Xa(43));d.position.set(-.462,8.89,14.52),d.scale.set(4.38,5.441,.088),this.add(d);let f=new lt(e,Xa(20));f.position.set(3.235,11.486,-12.541),f.scale.set(2.5,2,.1),this.add(f);let h=new lt(e,Xa(100));h.position.set(0,20,0),h.scale.set(1,.1,1),this.add(h)}dispose(){let e=new Set;this.traverse(t=>{t.isMesh&&(e.add(t.geometry),e.add(t.material))});for(let t of e)t.dispose()}};function Xa(n){return new Al({color:0,emissive:16777215,emissiveIntensity:n})}var vU={matte:{roughness:.75,metalness:0},gloss:{roughness:.25,metalness:.05},metal:{roughness:.3,metalness:.85}},E0=new Map;function cT(n,e="matte"){let t=`${e}:${n}`,i=E0.get(t);if(i)return i;let r=new ri(he({color:n},vU[e]));return E0.set(t,r),r}function lT(){E0.clear()}function Dt(n,e,t=0,i=0,r=0,o="matte"){let s=new lt(n,cT(e,o));return s.position.set(t,i,r),s.castShadow=!0,s.receiveShadow=!0,s}function _U(n,e){return new Ye(n).multiplyScalar(e).getHex()}function uT(n){n.traverse(e=>{if(!(e instanceof lt||e instanceof cs))return;e instanceof co&&e.dispose(),e.geometry.dispose(),(Array.isArray(e.material)?e.material:[e.material]).forEach(xU)})}function xU(n){for(let e of Object.values(n))e instanceof ln&&e.dispose();n.dispose()}function ms(n,e,t=n){let i=document.createElement("canvas");i.width=n,i.height=t;let r=i.getContext("2d");r&&e(r);let o=new bl(i);return o.colorSpace=an,o}function dT(){return ms(8,n=>{let e=n.createLinearGradient(0,0,0,512);e.addColorStop(0,"#88b5c9"),e.addColorStop(.45,"#c4dfd9"),e.addColorStop(.8,"#e6f1ea"),e.addColorStop(1,"#eaf2ea"),n.fillStyle=e,n.fillRect(0,0,8,512)},512)}function fT({text:n,fill:e,stroke:t,fontPx:i}){return ms(256,r=>{r.font=`800 ${i}px system-ui, -apple-system, sans-serif`,r.textAlign="center",r.textBaseline="middle",r.lineJoin="round",r.lineWidth=i*.18,r.strokeStyle=t,r.strokeText(n,128,132),r.fillStyle=e,r.fillText(n,128,132)})}function SU(){return ms(128,n=>{n.fillStyle="rgba(120, 72, 40, 0.75)";let e=(t,i,r,o)=>{n.beginPath(),n.ellipse(t,i,r,o,0,0,Math.PI*2),n.fill()};e(64,82,30,24),e(30,50,11,15),e(54,32,11,15),e(76,32,11,15),e(98,50,11,15)})}var EU={1:[[.5,.5]],2:[[.27,.27],[.73,.73]],3:[[.27,.27],[.5,.5],[.73,.73]],4:[[.27,.27],[.73,.27],[.27,.73],[.73,.73]],5:[[.27,.27],[.73,.27],[.5,.5],[.27,.73],[.73,.73]],6:[[.27,.27],[.73,.27],[.27,.5],[.73,.5],[.27,.73],[.73,.73]]};function hT(n){return ms(256,t=>{t.fillStyle="#fffaf0",t.fillRect(0,0,256,256);let i=n===1?"#d7263d":"#1d1d26";for(let[r,o]of EU[n]){let s=n===1?40:26,a=t.createRadialGradient(r*256-6,o*256-6,2,r*256,o*256,s);a.addColorStop(0,"#5a5a66"),a.addColorStop(.35,i),a.addColorStop(1,i),t.fillStyle=a,t.beginPath(),t.arc(r*256,o*256,s,0,Math.PI*2),t.fill()}})}function M0(){return ms(64,n=>{let e=n.createRadialGradient(32,32,2,32,32,32);e.addColorStop(0,"rgba(20,30,50,0.9)"),e.addColorStop(1,"rgba(20,30,50,0)"),n.fillStyle=e,n.fillRect(0,0,64,64)})}function pT(){return ms(256,n=>{n.shadowColor="rgba(15,25,15,0.9)",n.shadowBlur=36,n.shadowOffsetX=1e3,n.fillRect(-952,48,160,160),n.fillRect(-952,48,160,160)})}function mT(){return ms(64,n=>{let e=n.createRadialGradient(32,32,0,32,32,32);e.addColorStop(0,"rgba(255,255,255,1)"),e.addColorStop(1,"rgba(255,255,255,0)"),n.fillStyle=e,n.fillRect(0,0,64,64)})}function gT(n,e,t,i){let r=n==="jackpot"||n==="dog-prize",o=i*.45,s=i-o,a=new Pt;return a.add(Dt(new vo(t+.1,o,t+.1,2,.05),r?14263361:_U(e,.72),0,o/2,0,r?"metal":"matte"),Dt(new vo(t-.06,s+.04,t-.06,3,.09),e,0,o+s/2-.02,0,"gloss")),a}function yT(){let n=new Pt;n.add(Dt(new uo(.95,.11,8,28).rotateX(Math.PI/2),3116874,0,.1));let e=new _i(.07,8,6);for(let t=0;t<8;t++){let i=t/8*Math.PI*2;n.add(Dt(e,14100029,Math.cos(i)*.95,.2,Math.sin(i)*.95,"gloss"))}return n}function MU(){let n=new Pt;return n.add(Dt(new Hi(.17,.17,.55,16),15398655,0,.3,0,"gloss"),Dt(new Hi(.175,.175,.12,16),16757713,0,.17,0,"gloss"),Dt(new Hi(.19,.19,.08,16),16027569,0,.62,0,"gloss"),Dt(new Il(.09,.22,12),16769202,0,.77,0,"gloss")),n}function bU(){let n=new Pt;return n.add(Dt(new Hi(.3,.3,.05,20),16748472,0,.05,0,"gloss"),Dt(new _i(.12,12,10),16765408,0,.14,0,"gloss"),Dt(new uo(.15,.035,8,16).rotateX(Math.PI/2),16740261,0,.1,.3,"gloss")),n}function wU(){let n=new Pt,e=new _i(.03,6,6);return n.add(Dt(new _i(.28,16,12),16765503,0,.28,0,"gloss"),Dt(new _i(.18,12,10),16765503,0,.58,.14,"gloss"),Dt(new qn(.16,.05,.12),16747039,0,.55,.3,"gloss"),Dt(e,1118481,-.08,.63,.27,"gloss"),Dt(e,1118481,.08,.63,.27,"gloss")),n}function TU(){let n=new Pt;return n.add(Dt(new _i(.26,16,12),5223400,0,.26,0,"gloss"),Dt(new uo(.265,.04,6,20),16777215,0,.26,0,"gloss"),Dt(new uo(.265,.04,6,20).rotateY(Math.PI/2),15765424,0,.26,0,"gloss")),n}function CU(){let n=new Pt,e=new _i(.1,10,8);return n.add(Dt(new Hi(.07,.07,.6,10).rotateZ(Math.PI/2),16773584,0,.1),Dt(e,16773584,-.3,.16,.06),Dt(e,16773584,-.3,.16,-.06),Dt(e,16773584,.3,.16,.06),Dt(e,16773584,.3,.16,-.06)),n}function IU(){let n=new Pt,e=Dt(new vo(.4,.4,.4,2,.05),7258596,0,.2,0,"gloss");return e.rotation.y=.4,n.add(e),n}function AU(){let n=new Pt,e=new ii({map:SU(),transparent:!0,depthWrite:!1,toneMapped:!1}),t=new lt(new Yn(.9,.9).rotateX(-Math.PI/2),e);return t.position.y=.01,n.add(t),n}var vT={bottle:MU,pacifier:bU,duck:wU,ball:TU,bone:CU,block:IU,paw:AU};function _T(n,e){let t=new co(new _i(1,20,12),cT(15923196),n),i=new zt;for(let r=0;r<n;r++){let o=r/n*Math.PI*2,s=8+r*53%7,a=e+r%3*5,c=1.5+r%4*.6;i.position.set(Math.cos(o)*a,c-4,Math.sin(o)*a),i.scale.set(s,4,s),i.updateMatrix(),t.setMatrixAt(r,i.matrix)}return t.instanceMatrix.needsUpdate=!0,t}function xT(){let n=new Hi(.65,.65,.14,28).rotateX(Math.PI/2);return Dt(n,16763187,0,0,0,"metal")}var ST=["From my heart","A little love","For you","Remember this","Still yours","One more hug"],ET=["You are my sun, my moon, and all my stars.","If I know what love is, it is because of you.","I look at you and see the rest of my life in front of my eyes.","You are the finest, loveliest, tenderest person I have ever known.","My heart is and always will be yours.","Every love story is beautiful, but ours is my favorite.","In a sea of people, my eyes will always search for you.","Your voice is my favorite sound.","To the world you may be one person, but to one person you are the world.","I love to continue my life journey with you.","It started with Hi, and now we are sleeping as sandwiches in bed!","Kiki, Kirsten, Cleopatra, whatever your name is, I will always love you.","You make my days feel lighter just by existing.","Every moment with you feels like a small miracle.","Your smile is the one thing I never get tired of.","With you, even silence feels comfortable.","My world feels softer when you are in it.","Loving you feels natural, like breathing.","You make me happy in ways I cannot explain.","I still get butterflies when I think about you.","You are the calm I look for after a long day.","You make ordinary moments feel special.","I would rather fight with you than laugh with anyone else.","You make life make sense to me.","Every little thing you do stays in my heart and means everything to me.","You make me want to love harder and better.","I cannot believe I get to wake up and see you next to me!","Your presence feels like home.","You are the best part of every day I live.","Even your chaos feels beautiful to me.","You make my heart warm in the coldest moments.","Loving you is the most beautiful thing in my life.","You bring out the softest version of me.","My heart smiles every time you do.","I love the way we laugh at stupid things together.","You are the reason I sleep peacefully at night.","I would choose you in every universe.","You make my life feel complete without trying.","Your touch feels like a reset button to my soul.","You are my favorite place to rest.","Being close to you feels like everything is okay.","Your love feels like magic I cannot explain.","I never thought someone could mean this much to me.","You make love feel easy and real.","My favorite moments are the ones spent next to you.","You bring peace to parts of me I did not know needed it.","Every day with you feels meaningful.","You are the warmth I did not know I needed.","Your love feels like fresh air in my lungs.","I adore the way you exist.","You make my life taste sweeter.","Your laughter is medicine to my soul.","You have no idea how much you mean to me.","You make me feel lucky in ways I cannot describe.","Your presence changes my whole mood.","You are the person I want to come home to every day.","Being with you feels like my heart is finally resting.","You make my world quieter and louder at the same time.","I want to grow old laughing with you.","You are the reason I believe good people still exist.","Every part of me chooses you, every day.","You bring light into every dark place in my life.","Your softness is my favorite thing in the world.","You make loving someone feel effortless.","You are the only person my heart listens to.","I never get tired of loving you.","You make life feel worth it.","Your presence feels like a blessing.","You are the best accident life ever gave me.","I cherish everything about you, even the annoying parts.","You are the calm in my storm and the storm I still choose.","You give my life a warmth I cannot replace.","You are my favorite person to talk to about everything and nothing.","My heart chooses you before my mind even wakes up.","You give me peace in a world that does not rest.","You make my soul feel understood.","You are the definition of comfort for me.","You make my heart glow in ways I never expected.","I love the small moments the most when they are with you.","You make love feel safe.","Your existence is my favorite blessing.","You make my days feel brighter.","I fall for you in new ways every day.","You bring life into my life.","You are the sweetest part of my journey.","Your energy lifts me up even on my worst days.","I like who I am when I am loved by you.","Your love feels like home.","I am happiest when I am next to you.","You make my heart feel understood.","Loving you is the best thing that has ever happened to me.","You are the softness in my hard days.","Your presence alone fixes my mood.","You make me feel chosen in the most beautiful way.","You are the person I want to annoy forever.","You are the reason I look forward to the future.","Your love anchors me in every storm.","You make my world feel organized even when everything is chaos.","I like the person I am becoming with you.","You are my favorite chapter in this life.","You make my fears feel smaller.","Your warmth is my favorite feeling.","I love hearing you snore.","You make my nights softer and my mornings brighter.","You are the best thing I wake up to.","Your love feels like a story I want to read forever.","You make my life look beautiful even on bad days.","Your soul speaks to mine like it already knew me.","You make every part of love feel right.","You are the reason I sleep peacefully.","I wish I had met you earlier so I could love you longer.","You bring joy back into my days.","Your love feels like sunlight.","You make my heart feel full.","You are the softness in my loud world.","You make my lonely moments disappear.","Your smile is my daily motivation.","I feel you were created from me, and I feel complete with you.","You turn regular moments into memories.","Your love is my favorite adventure.","You make everything feel better without trying.","You make me feel at peace when I hear you walking around and talking to the girls.","You are the reason my heart beats calmly.","You make life feel lighter.","I love the way we just fit.","Your love is the peace I always needed.","You bring meaning into every day.","Your presence is my biggest comfort.","You are the person I want to share all my mornings with.","You make me believe in better days.","You are the love story I never want to end.","Your touch heals parts of me I did not realize were hurting.","You bring clarity to my life.","Your love is my favorite place to stay.","You are the calmness my soul searched for.","You make everything feel like it will be okay.","Your heart is the safest place mine has ever been.","I love how we can be silly together and still feel perfect.","Your place in my heart will remain forever.","Your love gives my life direction.","You are the reason I believe in good things.","You complete me in ways I did not know I needed.","You are the softness I fall into every day.","I adore the way you exist in the world.","Your soul feels familiar to mine.","You make my life feel like a warm place.","You are my favorite kind of peace.","Your presence feels like a hug.","I am grateful for you every day.","You give me something to look forward to.","You are the person I never want to lose.","Your love is the home I have been looking for.","You make my future look brighter.","You are my favorite type of chaos.","You make everything feel less scary.","Your love makes me the happiest.","I love how natural everything feels with you.","You are the person I want to grow with.","You make my heart feel warm and alive.","You are my peace in human form.","Your energy matches mine in the best way.","You are the person my heart runs to.","You make life exciting and calm at the same time.","Your love feels like destiny.","You are the missing piece I did not know I needed.","You make me smile without even being here.","Your love is my favorite routine.","You make the world feel softer.","You are my heart first and last choice.","You make even chaos feel meaningful.","Your love teaches me patience and passion.","You are the reason I try every day.","You bring out the gentlest version of me.","You are the comfort I did not know I wanted.","Your love fills every empty space in me.","You make my heart feel understood.","You are the person I want next to me through everything.","Your love is my favorite blessing.","You make life feel complete.","You are the softness after a long day.","You bring balance into my chaos.","Your love is the most beautiful part of my life.","You make every moment feel important.","You are the person I never want to stop loving.","Your presence gives me courage."],RU=["Mom, I am Sebastian Rayyan, and I am already happy when I hear your voice.","Mom, I may be small, but my love for you is bigger than this whole room.","Mom, thank you for holding me before I can even say thank you.","Mom, Sebastian Rayyan loves your smile more than anything.","Mom, every kick, little wiggle, and sleepy moment is for you.","Mom, I cannot wait to hold your hand for the first time.","Mom, you are my safe place, even before I am born.","Mom, your heart is already my favorite home.","Mom, I am practicing my first smile for you.","Mom, Sebastian Rayyan promises to fill your life with giggles and love."],b0=["Sebastian Rayyan is sending you love, even while you are playing!","Sebastian Rayyan thinks his mom is the best player here.","A tiny hug from Sebastian Rayyan for your next roll.","Sebastian Rayyan is cheering for you from the softest place in the world.","You are doing wonderfully, Mom.","One little belly wiggle from Sebastian Rayyan for good luck.","Sebastian Rayyan believes your next number will be lucky.","Love travels through every roll of the dice.","Your little family is cheering for you together.","Every turn is another chance to make Mom smile.","Sebastian Rayyan has already chosen you as his favorite person.","A tiny heartbeat is sending you a big hug."],DU=["This Christmas is our first together in our first house. Merry Christmas, Mom. I hope every Christmas after this is spent with you.","Happy New Year, Mom. May this new year bring you happiness, joy, success, and love.","Happy first Hi anniversary, Mom. I love you forever and always.","Happy birthday, Mom. I hope we grow old together, and I will always love you.","Happy anniversary, Mom. That special yes was the beginning of our beautiful story."],NU=[...ET,...RU,...DU],w0=NU.map((n,e)=>({title:e<ET.length?ST[e%ST.length]:"A message for Mom",message:n,funFact:void 0}));var vp={7:{title:"Dunkin $10 gift card",message:"Enjoy your coffee Mama!! Woof Woof",headerImage:["assets/prizes/win-7.png"],blocks:[{type:"image",src:"assets/prizes/dunkin.png",alt:"Dunkin $10 Gift Card"},{type:"link",label:"Redeem your gift",href:"https://8g5xpqrt.r.us-east-1.awstrack.me/L0/https:%2F%2Fmerchant.wgiftcard.com%2Fdunkin%2F329%2F383465721%2FFSH6QRU2KC/2/010001a2aaa60346-0d521f88-30e2-4df5-b60a-eb1739876d28-000000/gVWlulAOFqaq4bRyr0svR0PDzWc=473"}]},13:{title:"JACKPOT!",message:"Congratulations! You hit the jackpot! 50$ Uber Eats",headerImage:["assets/prizes/jackpot-13.png"],jackpot:!0,blocks:[{type:"image",src:"assets/prizes/uber.png",alt:"Jackpot gifts"},{type:"link",label:"Redeem your gift",href:"http://wallet.uber.com/gift-card/redeem/058ca667-5680-4331-b1d1-d608714201cd?_csid=_xuJmWmtJyZ_Vdjord4sFg&state=U9fRSPWgU_Z_8-au0uD8bwxK6W_adf5UYR2s01Q9ULA%3D&effect=&sm_flow_id=CIpIgFpk"}]},3:{title:"25$ Master card",message:"Enjoy your Zukies Pie Mom!",headerImage:["assets/textures/dog-1.png","assets/textures/dog-2.png"],blocks:[{type:"text",text:"card number: 5456600015493526."},{type:"text",text:"Exp: 06/36 cvv: 927"},{type:"image",src:"assets/prizes/zukies-pie.jpg",alt:"Zukies Pie"},{type:"link",label:"Redeem your gift",href:"https://url2553.orders.mastercardgiftcard.com/ls/click?upn=u001.JScWgCWUyfZdMC7u3Fz9ZiQvzoy1so2rosnEoHzfceVjKMOFcAsZT-2BW9cXR7WZyGziS-2Fcm2meC2D7nOWGsYT9qidOfpc0UCrdXjTNp5n67bsgupExO-2Bcc23TgddIdC63c9qb71U-2BaLTP2y8GAGhxlV8ZEjOzpowOi7dVVrhvKOSFpzX0KMsJIsCeFe2RinukD8mcmvjwBpR3B50YIOO-2BTtkvSpsDnJjB9ofstYmZzPMuSYbx-2FuORLLdnHKcpg4Ylo7PANOIA6o5oj4LI4pvsNM7-2FHJb-2B6aiTtqtI6oEx8Ta8p94PxMVs6wKmBaBKShc8EjNXzwNF-2BREbtldaFsNovWhzGOulWqMT2tbwFp3menbWBJ2YABnRi-2FN13mjIAcf-2FplGiXxMdJZ-2BQDGUdnUavvH1L0s1lkyuuFMWcUfpw9bo-3DjTfL_-2BjnxFuJS6MykvkaTRyF7CndqlpHWBCyT0sO-2BGWrevxnMvvkcwY-2F8BdRMag92sU2439Y6P7XJ1YYGfiKAWudFxUVOo50h393O1TJpsh3F79mgpL6-2F1AwbqkAqSiLT-2FR-2B3vxDoLKDGuOvIJsg9DdTps6mZ3KOxOEX3KlIP0yEUMCCtyZhj4jXOxixHQzl-2FECUdQvd9n-2FXabJKT5D3RpWQWDiCcsCU00lgk1o4ahxEz-2BlaeoyNAUJbTrfzo1ygio46EbToaJTNoy935GlNbSmTpBA-3D-3D"}]},17:{title:"25$ Master card",message:"Enjoy your Zukies Pie Mom!",headerImage:["assets/textures/dog-1.png","assets/textures/dog-2.png"],blocks:[{type:"text",text:"card number: 5456600015493526."},{type:"text",text:"Exp: 06/36 cvv: 927"},{type:"image",src:"assets/prizes/zukies-pie.jpg",alt:"Zukies Pie"},{type:"link",label:"Redeem your gift",href:"https://url2553.orders.mastercardgiftcard.com/ls/click?upn=u001.JScWgCWUyfZdMC7u3Fz9ZiQvzoy1so2rosnEoHzfceVjKMOFcAsZT-2BW9cXR7WZyGziS-2Fcm2meC2D7nOWGsYT9qidOfpc0UCrdXjTNp5n67bsgupExO-2Bcc23TgddIdC63c9qb71U-2BaLTP2y8GAGhxlV8ZEjOzpowOi7dVVrhvKOSFpzX0KMsJIsCeFe2RinukD8mcmvjwBpR3B50YIOO-2BTtkvSpsDnJjB9ofstYmZzPMuSYbx-2FuORLLdnHKcpg4Ylo7PANOIA6o5oj4LI4pvsNM7-2FHJb-2B6aiTtqtI6oEx8Ta8p94PxMVs6wKmBaBKShc8EjNXzwNF-2BREbtldaFsNovWhzGOulWqMT2tbwFp3menbWBJ2YABnRi-2FN13mjIAcf-2FplGiXxMdJZ-2BQDGUdnUavvH1L0s1lkyuuFMWcUfpw9bo-3DjTfL_-2BjnxFuJS6MykvkaTRyF7CndqlpHWBCyT0sO-2BGWrevxnMvvkcwY-2F8BdRMag92sU2439Y6P7XJ1YYGfiKAWudFxUVOo50h393O1TJpsh3F79mgpL6-2F1AwbqkAqSiLT-2FR-2B3vxDoLKDGuOvIJsg9DdTps6mZ3KOxOEX3KlIP0yEUMCCtyZhj4jXOxixHQzl-2FECUdQvd9n-2FXabJKT5D3RpWQWDiCcsCU00lgk1o4ahxEz-2BlaeoyNAUJbTrfzo1ygio46EbToaJTNoy935GlNbSmTpBA-3D-3D"}]}};var T0=18,PU=13,OU={5:"dog-2",17:"dog-1"},LU=Object.entries(vp).filter(([,n])=>!n.jackpot).map(([n])=>Number(n)),FU=n=>({kind:n.jackpot?"jackpot":"win",title:n.title,message:n.message,headerImage:n.headerImage,blocks:n.blocks}),kU=n=>{let e=OU[n];return n===0?{index:n,kind:"start",label:"START"}:n===PU?{index:n,kind:"jackpot",label:"JACKPOT"}:e?{index:n,kind:"dog-prize",label:"Dog prize",dogId:e}:{index:n,kind:"normal",label:"Festive tile"}},UU=Array.from({length:T0},(n,e)=>kU(e)),Za=()=>Math.floor(Math.random()*6)+1,BU=n=>{let e=[];for(let t=1;t<=6;t++)for(let i=1;i<=6;i++)for(let r=1;r<=6;r++)t+i+r===n&&e.push([t,i,r]);return e[Math.floor(Math.random()*e.length)]??[1,1,1]},HU=()=>rt(he({kind:"message"},w0[Math.floor(Math.random()*w0.length)]),{funFact:b0[Math.floor(Math.random()*b0.length)]}),_o=class n{tiles=UU;currentTileState=bn(0);luckyNumbersState=bn(LU);lastRollState=bn(null);isRollingState=bn(!1);activeCardState=bn(null);currentTileIndex=this.currentTileState.asReadonly();luckyNumbers=this.luckyNumbersState.asReadonly();lastRoll=this.lastRollState.asReadonly();isRolling=this.isRollingState.asReadonly();activeCard=this.activeCardState.asReadonly();generateRoll(){let e;if(Math.random()<.6){let o=this.currentTileState(),s=Object.keys(vp).map(Number).map(c=>(c-o+T0)%T0).filter(c=>c>=3&&c<=18),a=s[Math.floor(Math.random()*s.length)]??Za()+Za()+Za();e=BU(a)}else e=[Za(),Za(),Za()];let[t,i,r]=e;return this.isRollingState.set(!0),{d1:t,d2:i,d3:r,values:e,total:t+i+r}}revealRoll(e){this.lastRollState.set(e)}setCurrentTile(e){this.currentTileState.set(e)}resolveLanding(e){this.currentTileState.set(e),this.isRollingState.set(!1);let t=vp[e];this.activeCardState.set(t?FU(t):HU())}dismissCard(){this.activeCardState.set(null)}static \u0275fac=function(t){return new(t||n)};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})};var C0=.35,xo=class n{fireworkBurstDelayMs=C0*1e3;ctx;out;noiseBuffer;music;unlock(){let e=this.context();e.state==="suspended"&&e.resume(),this.startChristmasMusic()}roll(){for(let e=0;e<24;e++){let t=e*.055+Math.random()*.02,i=1-e/34;this.noise(t,.035,{gain:.5*i,filter:"bandpass",freq:1600+Math.random()*2400,q:2}),e%3===0&&this.tone(220+Math.random()*80,t,.06,{gain:.18*i,endFreq:110})}this.tone(150,1.4,.18,{gain:.3,endFreq:70})}hop(){this.tone(320,0,.16,{type:"triangle",gain:.22,endFreq:760})}noWin(){let e=[[311,0,.25,.95],[293,.28,.25,.95],[277,.56,.25,.95],[220,.84,.8,.75]];for(let[t,i,r,o]of e)this.tone(t,i,r,{type:"sawtooth",gain:.16,endFreq:t*o,lowpass:900})}win(){[523.25,659.25,783.99,1046.5].forEach((e,t)=>this.bell(e,t*.12,.9));for(let e=0;e<8;e++)this.tone(2200+Math.random()*2200,.5+e*.07,.09,{type:"triangle",gain:.08})}jackpot(){let e=(t,i,r)=>t.forEach(o=>this.tone(o,i,r,{type:"sawtooth",gain:.09,attack:.03,lowpass:2200}));e([262,330,392],0,.16),e([262,330,392],.2,.16),e([262,330,392],.4,.16),e([262,330,392,523],.6,1.3),e([294,392,494,587],1.9,.3),e([392,494,587,784],2.3,2),[523.25,659.25,783.99,1046.5,1318.5,1568].forEach((t,i)=>this.bell(t,.6+i*.1,1.2));for(let t=0;t<40;t++)this.tone(1800+Math.random()*3e3,.8+Math.random()*3.2,.1,{type:"triangle",gain:.06});for(let t=0;t<140;t++)this.noise(.9+Math.random()*3.6,.025,{gain:.12,filter:"highpass",freq:1500})}firework(){this.tone(600,0,C0,{gain:.07,endFreq:2400,attack:.05});let e=C0;this.noise(e,.6,{gain:.9,filter:"lowpass",freq:500,endFreq:70}),this.tone(90,e,.5,{gain:.7,endFreq:40,attack:.005});for(let t=0;t<20;t++)this.noise(e+.15+Math.random()*1,.02,{gain:.25,filter:"highpass",freq:3500})}bell(e,t,i){this.tone(e,t,i,{gain:.16,attack:.005}),this.tone(e*2.01,t,i*.6,{gain:.06,attack:.005})}startChristmasMusic(){if(this.music){this.music.paused&&this.music.play();return}this.music=new Audio("assets/audio/christmas-jingle-bells.mp3"),this.music.loop=!0,this.music.volume=.28,this.music.play()}tone(e,t,i,r={}){let o=this.context(),s=o.currentTime+t,a=o.createOscillator();a.type=r.type??"sine",a.frequency.setValueAtTime(e,s),r.endFreq&&a.frequency.exponentialRampToValueAtTime(r.endFreq,s+i);let c=o.createGain();if(c.gain.setValueAtTime(1e-4,s),c.gain.exponentialRampToValueAtTime(r.gain??.2,s+(r.attack??.01)),c.gain.exponentialRampToValueAtTime(1e-4,s+i),r.lowpass){let l=o.createBiquadFilter();l.type="lowpass",l.frequency.value=r.lowpass,a.connect(l).connect(c)}else a.connect(c);c.connect(this.output()),a.start(s),a.stop(s+i+.05)}noise(e,t,i={}){let r=this.context(),o=r.currentTime+e,s=r.createBufferSource();s.buffer=this.noiseSource(r);let a=r.createBiquadFilter();a.type=i.filter??"lowpass",a.frequency.setValueAtTime(i.freq??1e3,o),i.endFreq&&a.frequency.exponentialRampToValueAtTime(i.endFreq,o+t),a.Q.value=i.q??.7;let c=r.createGain();c.gain.setValueAtTime(i.gain??.3,o),c.gain.exponentialRampToValueAtTime(1e-4,o+t),s.connect(a).connect(c).connect(this.output()),s.start(o,Math.random()),s.stop(o+t+.05)}noiseSource(e){if(!this.noiseBuffer){let t=e.createBuffer(1,e.sampleRate*2,e.sampleRate),i=t.getChannelData(0);for(let r=0;r<i.length;r++)i[r]=Math.random()*2-1;this.noiseBuffer=t}return this.noiseBuffer}context(){if(!this.ctx){this.ctx=new AudioContext;let e=this.ctx.createGain();e.gain.value=.8;let t=this.ctx.createDynamicsCompressor();e.connect(t).connect(this.ctx.destination),this.out=e}return this.ctx}output(){return this.context(),this.out}static \u0275fac=function(t){return new(t||n)};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})};var So={girl:{url:"assets/textures/girl.png",backUrl:"assets/textures/girl-back.png",height:6.5},"dog-1":{url:"assets/textures/dog-1.png",height:4.3},"dog-2":{url:"assets/textures/dog-2.png",height:5.4},"dog-3":{url:"assets/textures/dog-3.png",height:4},"prize-7":{url:"assets/prizes/win-7.png",height:3.2},jackpot:{url:"assets/textures/santa-jackpot.png",height:3},santa:{url:"assets/textures/santa-baby.png",height:3.6}},MT="dog-2",VU="assets/textures/board.jpg",zU="assets/textures/floor.jpg",GU=160,bT=13,jU=15136734,xp=40,wT=xp*1.75,TT=.5,WU=10260352,Xl=Math.PI/4,$U=2,CT=[0,5,9,14],qU=4,IT=-.08,Eo=.22,_p=2,YU=.7,XU=-1.6,ZU=1.6,KU=new F(0,0,-4.6),JU=1.9,QU=.62,e3=["assets/textures/tree-1.png","assets/textures/tree-2.png"],t3=24,AT=20,n3=32,RT=.35,i3=1.6,r3=1.1,o3=.1,s3=1.2,DT=.35,a3=.5,c3=1.3,NT=8,l3=-.62,u3=.35,d3=.05,f3=2,Zl=650,PT=68,OT=32,h3=.88,p3=.42,m3=15397610,g3=.0065,y3=.9,v3=2.4,_3=1.3,LT=110,x3=new F(0,22.8,27.1),S3=new F(0,0,-6),FT=.7,E3=3.5,M3=1.8,kT=new F(0,0,1),UT=[3,4,1,6,2,5],b3=[new F(1,0,0),new F(-1,0,0),new F(0,1,0),new F(0,-1,0),new F(0,0,1),new F(0,0,-1)],BT=[15233146,7258596,9425532,16044894,15899840,16754794],w3={start:()=>5941734,normal:n=>BT[n%BT.length],"dog-prize":()=>15769675,jackpot:()=>16763187},T3={text:"START",fill:"#ffffff",stroke:"#2d6fa3",fontPx:64},I0={normal:{fill:"#ffffff",stroke:"#4a5d73"},lucky:{fill:"#ffe066",stroke:"#8a5a00"},jackpot:{fill:"#ffffff",stroke:"#b3122a"}},C3=["bottle","pacifier"],I3=["duck","ball","bone","block","paw"],A3=.7,R3=n=>((n+Math.PI)%(2*Math.PI)+2*Math.PI)%(2*Math.PI)-Math.PI,D3=(n,e,t)=>n+R3(e-n)*Math.min(t,1),N3=n=>1-(1-n)*(1-n),P3=()=>new F(Math.random()-.5,Math.random()-.5,Math.random()-.5).normalize();function HT(n){let e=n;return()=>{e=e+1831565813|0;let t=Math.imul(e^e>>>15,1|e);return t=t+Math.imul(t^t>>>7,61|t)^t,((t^t>>>14)>>>0)/4294967296}}var Sp=class n{ngZone=oe($t);gameState=oe(_o);sound=oe(xo);tiles=this.gameState.tiles;scene=new as;camera=new In(50,1,.1,400);diceGroup=new Pt;girl=new Pt;dog=new Pt;centerpiece=new Pt;girlMover={object:this.girl,yaw:0,moving:!1};dogMover={object:this.dog,yaw:0,moving:!1};billboards=[];spinners=[];tasks=new Set;cameraTarget=new F;scratch=new F;tileCenters=[];girlStands=[];dogStands=[];lights=[];renderer;generation=0;envTarget;skyTexture;goldLight;boardTop;floor;snow;dice=[];diceShadows=[];rafId=0;lastTime=0;elapsed=0;cameraZoom=1;girlTileIndex=0;tileDecorators={start:(e,t)=>{this.addFlatText(T3,t,2.8),this.addWreath(e.index)},normal:(e,t)=>this.addLuckyPrizePicture(e.index,t),"dog-prize":(e,t)=>{e.dogId===MT?this.addProp("paw",e.index):this.addSeatedDog(e,t)},jackpot:(e,t)=>this.addJackpotCoin(t)};init(e){if(this.renderer)return;let t=new pp({canvas:e,antialias:!0,powerPreference:"high-performance"});t.shadowMap.enabled=!0,t.shadowMap.type=ls,t.toneMapping=Ll,t.toneMappingExposure=h3,this.renderer=t,this.buildScene(t),this.resize(e.clientWidth,e.clientHeight),this.snapCamera(),this.loadBoardTexture(),this.loadFloorTexture(),this.ngZone.runOutsideAngular(()=>{this.lastTime=performance.now(),this.rafId=requestAnimationFrame(this.tick)})}resize(e,t){let i=this.renderer;!i||e===0||t===0||(i.setPixelRatio(Math.min(window.devicePixelRatio||1,f3)),i.setSize(e,t,!1),this.camera.aspect=e/t,this.camera.updateProjectionMatrix(),this.cameraZoom=Math.min(Math.max(1,.75/this.camera.aspect),M3),this.layoutDice())}async rollDice(e){this.diceGroup.visible=!0;let t=this.dice.map(()=>({axis:P3(),speed:12+Math.random()*10})),i=0;await this.animate(s=>{i+=s;let a=Math.min(i/s3,1);return this.dice.forEach((c,l)=>{c.rotateOnWorldAxis(t[l].axis,t[l].speed*s),c.position.y=Math.sin(a*Math.PI)*.9}),this.updateDiceShadows(),a>=1});let r=this.dice.map(s=>s.quaternion.clone()),o=e.values.map(s=>this.faceQuaternion(s));i=0,await this.animate(s=>{i+=s;let a=N3(Math.min(i/DT,1));return this.dice.forEach((c,l)=>c.quaternion.slerpQuaternions(r[l],o[l],a)),this.updateDiceShadows(),i>=DT}),await this.wait(a3)}async moveGirl(e,t){this.diceGroup.visible=!1,this.girlMover.moving=!0;for(let i=0;i<e;i++){let r=this.girlTileIndex,o=(r+1)%this.tiles.length;this.sound.hop(),await Promise.all([this.hop(this.girlMover,this.girlStands[r],this.girlStands[o]),this.hop(this.dogMover,this.dogStands[r],this.dogStands[o],o3,r3)]),this.girlTileIndex=o,this.ngZone.run(()=>t?.(o))}return this.girlMover.moving=!1,this.girlTileIndex}dispose(){cancelAnimationFrame(this.rafId),this.rafId=0,this.tasks.clear();for(let e of this.lights)e.shadow.dispose();this.lights.length=0,this.goldLight=void 0,uT(this.scene),this.skyTexture?.dispose(),this.skyTexture=void 0,this.envTarget?.dispose(),this.envTarget=void 0,this.scene.background=null,this.scene.environment=null,this.scene.fog=null,this.scene.clear(),this.camera.clear(),this.diceGroup.clear(),this.girl.clear(),this.dog.clear(),this.centerpiece.clear(),this.boardTop=void 0,this.floor=void 0,this.generation++;for(let e of this.billboards)e.back?.dispose();this.billboards.length=0,this.spinners.length=0,this.tileCenters.length=0,this.girlStands.length=0,this.dogStands.length=0,this.dice=[],this.diceShadows=[],this.snow=void 0,this.girlTileIndex=0,this.girlMover.yaw=0,this.girlMover.moving=!1,this.dogMover.yaw=0,lT(),this.renderer?.dispose(),this.renderer?.forceContextLoss(),this.renderer=void 0}tick=e=>{if(!this.renderer)return;this.rafId=requestAnimationFrame(this.tick);let t=Math.min(Math.max((e-this.lastTime)/1e3,0),d3);this.lastTime=e,this.elapsed+=t,this.runTasks(t),this.updateAmbient(t),this.updateCamera(1-Math.exp(-t*E3)),this.renderer.render(this.scene,this.camera)};animate(e){return new Promise(t=>{this.tasks.add({update:e,resolve:()=>this.ngZone.run(t)})})}wait(e){let t=0;return this.animate(i=>(t+=i)>=e)}runTasks(e){for(let t of this.tasks)t.update(e)&&(this.tasks.delete(t),t.resolve())}hop(e,t,i,r=0,o=i3){let s=Math.atan2(i.x-t.x,i.z-t.z),a=-r/RT;return this.animate(c=>(a=Math.min(a+c/RT,1),a<0?!1:(e.object.position.lerpVectors(t,i,a),e.object.position.y+=Math.sin(a*Math.PI)*o,e.yaw=D3(e.yaw,s,c*14),e.object.rotation.y=e.yaw,a>=1)))}updateAmbient(e){this.updateSnow(e);for(let t of this.billboards){t.card.rotation.y=-t.holder.rotation.y;let{mover:i,front:r,back:o,material:s}=t;!i||!r||!o||(s.map=i.moving&&Math.cos(i.yaw)<0?o:r)}for(let t of this.spinners)t.rotation.y+=e*2;this.goldLight&&(this.goldLight.intensity=LT+Math.sin(this.elapsed*3.1)*8+Math.sin(this.elapsed*7.3)*5)}updateSnow(e){let t=this.snow;if(!t)return;let i=t.positions.array;for(let r=0;r<Zl;r++){let o=r*3,s=o+1;i[s]-=t.speeds[r]*e,i[o]+=Math.sin(this.elapsed*.7+t.phases[r])*.35*e,i[s]<0&&(i[s]=OT)}t.positions.needsUpdate=!0}updateCamera(e){this.scratch.copy(this.girl.position).multiplyScalar(FT),this.cameraTarget.lerp(this.scratch,e),this.camera.position.copy(this.cameraTarget).addScaledVector(x3,this.cameraZoom),this.camera.lookAt(this.scratch.copy(this.cameraTarget).add(S3))}snapCamera(){this.cameraTarget.copy(this.girl.position).multiplyScalar(FT),this.updateCamera(1)}buildScene(e){this.buildEnvironment(e),this.buildLights(),this.scene.add(this.camera),this.buildGround(),this.buildTiles(),this.buildCenterpiece(),this.buildCompanions(),this.buildScenery(),this.buildDice(),this.buildSnow()}buildEnvironment(e){let t=new qa(e),i=new yp;this.envTarget=t.fromScene(i,.04),i.dispose(),t.dispose(),this.scene.environment=this.envTarget.texture,this.scene.environmentIntensity=p3,this.skyTexture=dT(),this.scene.background=this.skyTexture,this.scene.fog=new yl(m3,g3)}buildLights(){let e=new Dl(13624319,16183270,y3),t=new Ba(16769976,v3);t.position.set(16,28,12),t.castShadow=!0,t.shadow.mapSize.set(4096,4096),t.shadow.camera.left=-40,t.shadow.camera.right=40,t.shadow.camera.top=36,t.shadow.camera.bottom=-36,t.shadow.camera.near=1,t.shadow.camera.far=90,t.shadow.bias=-4e-4,t.shadow.normalBias=.03,t.shadow.radius=3;let i=new Ba(10406143,_3);i.position.set(-16,14,-24);let r=new mo(16761446,LT,24,2);r.position.set(0,7,-3.2);let o=new mo(16738906,24,18,2);o.position.set(-8,5,6),this.goldLight=r,this.lights.push(t,i,r,o),this.scene.add(e,t,i,r,o)}buildGround(){let e=new ri({color:15923196,roughness:.9,metalness:0}),t=new lt(new Cl(GU,64).rotateX(-Math.PI/2),e);t.position.y=-.5,t.receiveShadow=!0,this.floor=e;let i=new ri({color:14412019,roughness:.85,metalness:0}),r=new ri({color:WU,roughness:.9,metalness:0}),o=new lt(new qn(xp,TT,xp),[r,r,i,r,r,r]);o.position.y=-TT/2,o.rotation.y=-Xl,o.receiveShadow=!0,this.boardTop=i;let s=new lt(new Yn(wT,wT).rotateX(-Math.PI/2),new ii({map:pT(),transparent:!0,depthWrite:!1,toneMapped:!1,fog:!1}));s.rotation.y=-Xl,s.position.set(0,-.49,2),this.scene.add(t,s,o,_T(14,105))}layoutTileCenters(){let e=xp/2-$U,t=[[e,e],[-e,e],[-e,-e],[e,-e]],i=Math.cos(Xl),r=Math.sin(Xl);CT.forEach((o,s)=>{let a=CT[s+1]??this.tiles.length,[c,l]=t[s],[u,d]=t[(s+1)%4];for(let f=o;f<a;f++){let h=(f-o)/(a-o),g=c+(u-c)*h,_=l+(d-l)*h;this.tileCenters[f]=new F(g*i-_*r,0,g*r+_*i)}})}buildTiles(){let e=this.pickTileItems();this.layoutTileCenters();for(let t of this.tiles){let i=this.tileCenters[t.index],r=gT(t.kind,w3[t.kind](t.index),qU,Eo-IT);r.position.set(i.x,IT,i.z),r.rotation.y=-Xl,this.scene.add(r);let o=this.tangentAt(t.index);this.girlStands[t.index]=i.clone().addScaledVector(o,YU).setY(Eo),this.dogStands[t.index]=i.clone().addScaledVector(o,XU).setY(Eo),t.kind!=="start"&&this.addNumber(t,i);let s=this.gameState.luckyNumbers().includes(t.index)?void 0:e.get(t.index);s&&this.addProp(s,t.index),this.tileDecorators[t.kind](t,i)}}buildCenterpiece(){let e=this.createCard(So.santa);e.position.set(0,So.jackpot.height*QU,.1),this.centerpiece.add(this.createCard(So.jackpot,4.6),e),this.centerpiece.position.copy(KU),this.centerpiece.scale.setScalar(JU),this.scene.add(this.centerpiece)}createCard(e,t=0,i){let r=new Pt,o=new ii({transparent:!0,alphaTest:.05,side:si}),s=new lt(new Yn(1,1).translate(0,.5,0),o);if(s.visible=!1,t>0){let c=new lt(new Yn(t,t*.5).rotateX(-Math.PI/2),new ii({map:M0(),transparent:!0,depthWrite:!1,toneMapped:!1,fog:!1}));c.position.y=.02,r.add(c)}r.add(s);let a=i&&he({card:s,material:o},i);return a&&this.billboards.push(a),this.loadCardTextures(s,o,e,a),r}buildCompanions(){let e=this.girlStands[0],t=Math.atan2(this.girlStands[1].x-e.x,this.girlStands[1].z-e.z);this.girl.add(this.createCard(So.girl,1.6,{holder:this.girl,mover:this.girlMover})),this.girl.position.copy(e),this.girlMover.yaw=this.girl.rotation.y=t,this.dog.add(this.createCard(So[MT],2.2,{holder:this.dog})),this.dog.position.copy(this.dogStands[0]),this.dogMover.yaw=this.dog.rotation.y=t,this.scene.add(this.girl,this.dog)}buildScenery(){this.addForest()}async addForest(){let e=await Promise.all(e3.map(o=>this.loadTexture(o)));if(e.some(o=>!o)){e.forEach(o=>o?.dispose());return}let t=new Yn(1,1).translate(0,.5,0),i=e.map(o=>new ii({map:o,alphaTest:.5,alphaToCoverage:!0,side:si})),r=HT(1225);for(let o=0;o<t3;o++){let s=Math.PI-.3+r()*(Math.PI+.6),a=38+r()*26,c=Math.floor(r()*i.length),{width:l,height:u}=e[c]?.image,d=AT+r()*(n3-AT),f=new lt(t,i[c]);f.scale.set(d*l/u,d,1),f.position.set(Math.cos(s)*a,-.45,Math.sin(s)*a*.85),this.scene.add(f)}}buildDice(){let e=new vo(1,1,1,4,.14),t=UT.map(o=>new ri({map:hT(o),roughness:.35,metalness:0})),i=M0(),r=new Yn(1.7,1.7);this.dice=[-1,0,1].map(o=>{let s=new lt(e,t);return s.position.x=o*c3,s}),this.diceShadows=this.dice.map(o=>{let s=new ii({map:i,transparent:!0,depthWrite:!1,toneMapped:!1,fog:!1}),a=new lt(r,s);return a.rotation.x=-1,a.position.set(o.position.x,l3,0),a}),this.diceGroup.add(...this.diceShadows,...this.dice),this.diceGroup.visible=!1,this.camera.add(this.diceGroup),this.updateDiceShadows()}updateDiceShadows(){this.dice.forEach((e,t)=>{let i=this.diceShadows[t],r=Math.max(e.position.y,0);i.position.x=e.position.x,i.scale.setScalar(Math.max(1-r*.35,.4)),i.material.opacity=Math.max(u3-r*.25,.05)})}layoutDice(){let e=this.camera.aspect,t=NT*Math.tan(a0.degToRad(this.camera.fov/2))*e,i=e>1.2?-t*.62:0;this.diceGroup.position.set(i,.8,-NT),this.diceGroup.scale.setScalar(Math.min(1,e*1.9))}buildSnow(){let e=new ti(new Float32Array(Zl*3),3),t=new Float32Array(Zl),i=new Float32Array(Zl);for(let a=0;a<Zl;a++)e.setXYZ(a,(Math.random()-.5)*2*PT,Math.random()*OT,(Math.random()-.5)*2*PT),t[a]=.7+Math.random()*1.1,i[a]=Math.random()*Math.PI*2;let r=new kn;r.setAttribute("position",e);let o=new La({map:mT(),size:.6,transparent:!0,opacity:.9,depthWrite:!1}),s=new cs(r,o);s.frustumCulled=!1,this.scene.add(s),this.snow={points:s,positions:e,speeds:t,phases:i}}pickTileItems(){let e=HT(2027),t=[...I3].sort(()=>e()-.5),i=[...C3,...t],r=new Map;for(let o of this.tiles)o.kind!=="normal"||e()>A3||r.set(o.index,i[r.size%i.length]);return r}addNumber(e,t){let i=this.gameState.luckyNumbers().includes(e.index),r=e.kind==="jackpot"?I0.jackpot:i?I0.lucky:I0.normal;this.addFlatText(he({text:String(e.index),fontPx:120},r),t,1.7)}addFlatText(e,t,i){let r=new ii({map:fT(e),transparent:!0,depthWrite:!1,toneMapped:!1}),o=new lt(new Yn(i,i).rotateX(-Math.PI/2),r);o.position.set(t.x,Eo+.01,t.z),this.scene.add(o)}addProp(e,t){let i=vT[e]();i.position.copy(this.inwardSide(t)).setY(Eo),i.scale.setScalar(_p),i.rotation.y=t*1.7%Math.PI,this.scene.add(i)}addLuckyPrizePicture(e,t){let i=e===7?So["prize-7"]:e===17?So["dog-1"]:void 0;if(!i)return;let r=new Pt;r.add(this.createCard(i,2.2,{holder:r})),r.position.copy(this.inwardSide(e)).setY(Eo),this.scene.add(r)}addWreath(e){let t=yT();t.scale.setScalar(.45*_p),t.position.copy(this.inwardSide(e)).setY(Eo),this.scene.add(t)}inwardSide(e){let t=this.tileCenters[e],i=this.tangentAt(e),r=new F(-i.z,0,i.x);return r.dot(t)>0&&r.negate(),t.clone().addScaledVector(r,ZU)}addSeatedDog(e,t){let i=e.dogId;if(!i)return;let r=new Pt;r.add(this.createCard(So[i],2.2,{holder:r}));let o=this.scratch.copy(t).setY(0).normalize();r.position.copy(t).addScaledVector(o,1).setY(Eo),r.rotation.y=Math.atan2(-o.x,-o.z),this.scene.add(r)}addJackpotCoin(e){let t=xT();t.position.set(e.x,1.5*_p,e.z),t.scale.setScalar(_p),this.spinners.push(t),this.scene.add(t)}async loadBoardTexture(){let e=this.boardTop;if(e)try{let t=await new ka().loadAsync(VU);if(this.boardTop!==e){t.dispose();return}t.colorSpace=an,t.anisotropy=this.renderer?.capabilities.getMaxAnisotropy()??1,e.color.set(16777215),e.map=t,e.needsUpdate=!0}catch{}}async loadFloorTexture(){let e=this.floor,t=await this.loadTexture(zU);if(!t||this.floor!==e||!e){t?.dispose();return}t.wrapS=t.wrapT=Ia,t.repeat.set(bT,bT),e.color.set(jU),e.map=t,e.needsUpdate=!0}async loadTexture(e){let t=this.generation;try{let i=await new ka().loadAsync(e);if(this.generation!==t){i.dispose();return}return i.colorSpace=an,i.anisotropy=this.renderer?.capabilities.getMaxAnisotropy()??1,i}catch{return}}async loadCardTextures(e,t,i,r){let[o,s]=await Promise.all([this.loadTexture(i.url),i.backUrl?this.loadTexture(i.backUrl):void 0]);if(!o){s?.dispose();return}let{width:a,height:c}=o.image;e.scale.set(i.height*a/c,i.height,1),t.map=o,t.needsUpdate=!0,e.visible=!0,r&&(r.front=o,r.back=s)}tangentAt(e){let t=this.tiles.length,i=this.tileCenters[(e+1)%t],r=this.tileCenters[(e-1+t)%t];return i.clone().sub(r).setY(0).normalize()}faceQuaternion(e){let t=b3[UT.indexOf(e)],i=new $n().setFromUnitVectors(t,kT),r=new $n().setFromAxisAngle(kT,(Math.random()-.5)*.3);return new $n().setFromEuler(new vi(-.25,(Math.random()-.5)*.3,0)).multiply(r).multiply(i)}static \u0275fac=function(t){return new(t||n)};static \u0275prov=ct({token:n,factory:n.\u0275fac,providedIn:"root"})};var O3=["boardCanvas"];function L3(n,e){if(n&1&&(Kt(0,"div",7)(1,"span",8),jn(2),vn(),Kt(3,"span",9),jn(4),vn()()),n&2){let t=e,i=hi();Xs("leaving",i.jumpsLeaving()),Zt(2),Ni(t),Zt(2),Ni(t===1?"JUMP":"JUMPS")}}var Ep=class n{gameState=oe(_o);boardScene=oe(Sp);sound=oe(xo);ngZone=oe($t);canvasRef=$E.required("boardCanvas");resizeObserver;jumpTimer;jumpsRemaining=bn(null);jumpsLeaving=bn(!1);rollDisabled=Bc(()=>this.gameState.isRolling()||this.gameState.activeCard()!==null);ngAfterViewInit(){let e=this.canvasRef().nativeElement;this.boardScene.init(e),this.observeResize(e)}ngOnDestroy(){this.jumpTimer&&clearTimeout(this.jumpTimer),this.resizeObserver?.disconnect(),this.resizeObserver=void 0,this.boardScene.dispose()}async rollDice(){if(this.rollDisabled())return;this.sound.unlock(),this.sound.roll();let e=this.gameState.generateRoll();await this.boardScene.rollDice(e),this.gameState.revealRoll(e),this.jumpsLeaving.set(!1),this.jumpsRemaining.set(e.total);let t=0,i=await this.boardScene.moveGirl(e.total,r=>{t++,this.jumpsRemaining.set(Math.max(1,e.total-t)),this.gameState.setCurrentTile(r)});this.jumpsLeaving.set(!0),this.jumpTimer=setTimeout(()=>{this.jumpsRemaining.set(null),this.jumpsLeaving.set(!1),this.gameState.resolveLanding(i)},650)}observeResize(e){this.ngZone.runOutsideAngular(()=>{this.resizeObserver=new ResizeObserver(([t])=>{let{width:i,height:r}=t.contentRect;i===0||r===0||this.boardScene.resize(i,r)}),this.resizeObserver.observe(e)})}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=Sr({type:n,selectors:[["app-game-board"]],viewQuery:function(t,i){t&1&&qd(i.canvasRef,O3,5),t&2&&ny()},decls:9,vars:3,consts:[["boardCanvas",""],["aria-label","Kiki's World game board",1,"board-canvas"],["aria-live","polite",1,"jump-counter",3,"leaving"],[1,"hud"],["type","button",1,"roll-button",3,"click","disabled"],["aria-hidden","true"],["src","assets/textures/baby-icon.png","width","32","height","32","alt","",1,"baby-icon"],["aria-live","polite",1,"jump-counter"],[1,"jump-number"],[1,"jump-label"]],template:function(t,i){if(t&1&&(Di(0,"canvas",1,0),Er(2,L3,5,4,"div",2),Kt(3,"div",3)(4,"button",4),Ys("click",function(){return i.rollDice()}),Kt(5,"span",5),jn(6,"\u{1F43E}"),vn(),jn(7),Di(8,"img",6),vn()()),t&2){let r;Zt(2),Mr((r=i.jumpsRemaining())?2:-1,r),Zt(2),Ki("disabled",i.rollDisabled()),Zt(3),Uc(" ",i.gameState.isRolling()?"ROLLING\u2026":"ROLL DICE!"," ")}},styles:['[_nghost-%COMP%]{position:fixed;inset:0;display:block;overflow:hidden;background:#b9e0d6;touch-action:none;user-select:none;-webkit-user-select:none;-webkit-tap-highlight-color:transparent}.board-canvas[_ngcontent-%COMP%]{position:absolute;inset:0;width:100%;height:100%;display:block;outline:none}.hud[_ngcontent-%COMP%]{position:absolute;inset:0;padding:env(safe-area-inset-top) env(safe-area-inset-right) env(safe-area-inset-bottom) env(safe-area-inset-left);pointer-events:none;color:#fff;font-family:Trebuchet MS,system-ui,-apple-system,sans-serif}.roll-button[_ngcontent-%COMP%]{position:absolute;left:50%;bottom:max(16px,env(safe-area-inset-bottom));transform:translate(-50%);pointer-events:auto;display:flex;align-items:center;justify-content:center;gap:10px;width:min(86%,340px);min-height:60px;border:0;border-radius:18px;background:linear-gradient(180deg,#6f93ad,#4d7390);color:#fff;font-family:inherit;font-size:1.5rem;font-weight:800;letter-spacing:.03em;text-shadow:0 2px 0 rgb(0 0 0 / .3);box-shadow:0 5px #34546b,0 10px 20px #0000004d;cursor:pointer;transition:filter .2s ease}.baby-icon[_ngcontent-%COMP%]{flex:none;width:1.4em;height:1.4em;max-height:100%;object-fit:contain}.roll-button[_ngcontent-%COMP%]:active:not(:disabled){filter:brightness(1.1)}.roll-button[_ngcontent-%COMP%]:disabled{filter:grayscale(.7) brightness(.85);cursor:not-allowed}.jump-counter[_ngcontent-%COMP%]{position:absolute;z-index:30;left:50%;top:18%;width:138px;height:138px;transform:translate(-50%,-50%);display:grid;place-content:center;text-align:center;pointer-events:none;border:3px solid rgb(255 244 173 / .95);border-radius:50%;background:radial-gradient(circle at 35% 28%,#fff9c9 0 8%,#f6ce65 31%,#dc8c3f 66%,#b55b35);color:#fff;box-shadow:0 0 0 8px #ffffff2e,0 10px 38px #58341c6b,inset 0 2px 10px #ffffffa6;text-shadow:0 3px 5px rgb(93 45 30 / .45);animation:_ngcontent-%COMP%_jump-enter .42s cubic-bezier(.16,1.25,.42,1)}.jump-counter[_ngcontent-%COMP%]:before, .jump-counter[_ngcontent-%COMP%]:after{content:"";position:absolute;inset:-16px;border:2px solid rgb(255 226 126 / .65);border-radius:50%;animation:_ngcontent-%COMP%_sparkle-ring 1.15s ease-out infinite}.jump-counter[_ngcontent-%COMP%]:after{inset:-28px;border-style:dotted;animation-duration:1.8s}.jump-counter.leaving[_ngcontent-%COMP%]{animation:_ngcontent-%COMP%_jump-leave .65s cubic-bezier(.4,0,.7,.25) forwards}.jump-number[_ngcontent-%COMP%]{display:block;font-family:Georgia,Times New Roman,serif;font-size:4.1rem;line-height:.82;letter-spacing:0}.jump-label[_ngcontent-%COMP%]{margin-top:9px;font-size:.82rem;font-weight:900;letter-spacing:.14em}@keyframes _ngcontent-%COMP%_jump-enter{0%{opacity:0;transform:translate(-50%,-50%) scale(.35) rotate(-12deg)}70%{opacity:1;transform:translate(-50%,-50%) scale(1.12) rotate(2deg)}to{opacity:1;transform:translate(-50%,-50%) scale(1) rotate(0)}}@keyframes _ngcontent-%COMP%_jump-leave{0%{opacity:1;transform:translate(-50%,-50%) scale(1);filter:brightness(1)}35%{opacity:1;transform:translate(-50%,-50%) scale(1.25) rotate(3deg);filter:brightness(1.45)}to{opacity:0;transform:translate(-50%,-50%) scale(.15) rotate(18deg);filter:blur(8px) brightness(2)}}@keyframes _ngcontent-%COMP%_sparkle-ring{0%{opacity:.8;transform:scale(.82)}to{opacity:0;transform:scale(1.18)}}@media(orientation:landscape){.roll-button[_ngcontent-%COMP%]{left:4%;bottom:18%;width:240px;transform:rotate(-12deg)}}']})};var A0={};(function n(e,t,i,r){var o=!!(e.Worker&&e.Blob&&e.Promise&&e.OffscreenCanvas&&e.OffscreenCanvasRenderingContext2D&&e.HTMLCanvasElement&&e.HTMLCanvasElement.prototype.transferControlToOffscreen&&e.URL&&e.URL.createObjectURL),s=typeof Path2D=="function"&&typeof DOMMatrix=="function",a=(function(){if(!e.OffscreenCanvas)return!1;try{var T=new OffscreenCanvas(1,1),b=T.getContext("2d");b.fillRect(0,0,1,1);var ee=T.transferToImageBitmap();b.createPattern(ee,"no-repeat")}catch{return!1}return!0})();function c(){}function l(T){var b=t.exports.Promise,ee=b!==void 0?b:e.Promise;return typeof ee=="function"?new ee(T):(T(c,c),null)}var u=(function(T,b){return{transform:function(ee){if(T)return ee;if(b.has(ee))return b.get(ee);var le=new OffscreenCanvas(ee.width,ee.height),H=le.getContext("2d");return H.drawImage(ee,0,0),b.set(ee,le),le},clear:function(){b.clear()}}})(a,new Map),d=(function(){var T=Math.floor(16.666666666666668),b,ee,le={},H=0;return typeof requestAnimationFrame=="function"&&typeof cancelAnimationFrame=="function"?(b=function(te){var ie=Math.random();return le[ie]=requestAnimationFrame(function re(ne){H===ne||H+T-1<ne?(H=ne,delete le[ie],te()):le[ie]=requestAnimationFrame(re)}),ie},ee=function(te){le[te]&&cancelAnimationFrame(le[te])}):(b=function(te){return setTimeout(te,T)},ee=function(te){return clearTimeout(te)}),{frame:b,cancel:ee}})(),f=(function(){var T,b,ee={};function le(H){function te(ie,re){H.postMessage({options:ie||{},callback:re})}H.init=function(re){var ne=re.transferControlToOffscreen();H.postMessage({canvas:ne},[ne])},H.fire=function(re,ne,be){if(b)return te(re,null),b;var $e=Math.random().toString(36).slice(2);return b=l(function(xe){function Le(ze){ze.data.callback===$e&&(delete ee[$e],H.removeEventListener("message",Le),b=null,u.clear(),be(),xe())}H.addEventListener("message",Le),te(re,$e),ee[$e]=Le.bind(null,{data:{callback:$e}})}),b},H.reset=function(){H.postMessage({reset:!0});for(var re in ee)ee[re](),delete ee[re]}}return function(){if(T)return T;if(!i&&o){var H=["var CONFETTI, SIZE = {}, module = {};","("+n.toString()+")(this, module, true, SIZE);","onmessage = function(msg) {","  if (msg.data.options) {","    CONFETTI(msg.data.options).then(function () {","      if (msg.data.callback) {","        postMessage({ callback: msg.data.callback });","      }","    });","  } else if (msg.data.reset) {","    CONFETTI && CONFETTI.reset();","  } else if (msg.data.resize) {","    SIZE.width = msg.data.resize.width;","    SIZE.height = msg.data.resize.height;","  } else if (msg.data.canvas) {","    SIZE.width = msg.data.canvas.width;","    SIZE.height = msg.data.canvas.height;","    CONFETTI = module.exports.create(msg.data.canvas);","  }","}"].join(`
`);try{T=new Worker(URL.createObjectURL(new Blob([H])))}catch(te){return typeof console<"u"&&typeof console.warn=="function"&&console.warn("\u{1F38A} Could not load worker",te),null}le(T)}return T}})(),h={particleCount:50,angle:90,spread:45,startVelocity:45,decay:.9,gravity:1,drift:0,ticks:200,x:.5,y:.5,shapes:["square","circle"],zIndex:100,colors:["#26ccff","#a25afd","#ff5e7e","#88ff5a","#fcff42","#ffa62d","#ff36ff"],disableForReducedMotion:!1,scalar:1};function g(T,b){return b?b(T):T}function _(T){return T!=null}function p(T,b,ee){return g(T&&_(T[b])?T[b]:h[b],ee)}function m(T){return T<0?0:Math.floor(T)}function S(T,b){return Math.floor(Math.random()*(b-T))+T}function I(T){return parseInt(T,16)}function w(T){return T.map(A)}function A(T){var b=String(T).replace(/[^0-9a-f]/gi,"");return b.length<6&&(b=b[0]+b[0]+b[1]+b[1]+b[2]+b[2]),{r:I(b.substring(0,2)),g:I(b.substring(2,4)),b:I(b.substring(4,6))}}function C(T){var b=p(T,"origin",Object);return b.x=p(b,"x",Number),b.y=p(b,"y",Number),b}function y(T){T.width=document.documentElement.clientWidth,T.height=document.documentElement.clientHeight}function E(T){var b=T.getBoundingClientRect();T.width=b.width,T.height=b.height}function k(T){var b=document.createElement("canvas");return b.style.position="fixed",b.style.top="0px",b.style.left="0px",b.style.pointerEvents="none",b.style.zIndex=T,b}function P(T,b,ee,le,H,te,ie,re,ne){T.save(),T.translate(b,ee),T.rotate(te),T.scale(le,H),T.arc(0,0,1,ie,re,ne),T.restore()}function L(T){var b=T.angle*(Math.PI/180),ee=T.spread*(Math.PI/180);return{x:T.x,y:T.y,wobble:Math.random()*10,wobbleSpeed:Math.min(.11,Math.random()*.1+.05),velocity:T.startVelocity*.5+Math.random()*T.startVelocity,angle2D:-b+(.5*ee-Math.random()*ee),tiltAngle:(Math.random()*(.75-.25)+.25)*Math.PI,color:T.color,shape:T.shape,tick:0,totalTicks:T.ticks,decay:T.decay,drift:T.drift,random:Math.random()+2,tiltSin:0,tiltCos:0,wobbleX:0,wobbleY:0,gravity:T.gravity*3,ovalScalar:.6,scalar:T.scalar,flat:T.flat}}function U(T,b){b.x+=Math.cos(b.angle2D)*b.velocity+b.drift,b.y+=Math.sin(b.angle2D)*b.velocity+b.gravity,b.velocity*=b.decay,b.flat?(b.wobble=0,b.wobbleX=b.x+10*b.scalar,b.wobbleY=b.y+10*b.scalar,b.tiltSin=0,b.tiltCos=0,b.random=1):(b.wobble+=b.wobbleSpeed,b.wobbleX=b.x+10*b.scalar*Math.cos(b.wobble),b.wobbleY=b.y+10*b.scalar*Math.sin(b.wobble),b.tiltAngle+=.1,b.tiltSin=Math.sin(b.tiltAngle),b.tiltCos=Math.cos(b.tiltAngle),b.random=Math.random()+2);var ee=b.tick++/b.totalTicks,le=b.x+b.random*b.tiltCos,H=b.y+b.random*b.tiltSin,te=b.wobbleX+b.random*b.tiltCos,ie=b.wobbleY+b.random*b.tiltSin;if(T.fillStyle="rgba("+b.color.r+", "+b.color.g+", "+b.color.b+", "+(1-ee)+")",T.beginPath(),s&&b.shape.type==="path"&&typeof b.shape.path=="string"&&Array.isArray(b.shape.matrix))T.fill(G(b.shape.path,b.shape.matrix,b.x,b.y,Math.abs(te-le)*.1,Math.abs(ie-H)*.1,Math.PI/10*b.wobble));else if(b.shape.type==="bitmap"){var re=Math.PI/10*b.wobble,ne=Math.abs(te-le)*.1,be=Math.abs(ie-H)*.1,$e=b.shape.bitmap.width*b.scalar,xe=b.shape.bitmap.height*b.scalar,Le=new DOMMatrix([Math.cos(re)*ne,Math.sin(re)*ne,-Math.sin(re)*be,Math.cos(re)*be,b.x,b.y]);Le.multiplySelf(new DOMMatrix(b.shape.matrix));var ze=T.createPattern(u.transform(b.shape.bitmap),"no-repeat");ze.setTransform(Le),T.globalAlpha=1-ee,T.fillStyle=ze,T.fillRect(b.x-$e/2,b.y-xe/2,$e,xe),T.globalAlpha=1}else if(b.shape==="circle")T.ellipse?T.ellipse(b.x,b.y,Math.abs(te-le)*b.ovalScalar,Math.abs(ie-H)*b.ovalScalar,Math.PI/10*b.wobble,0,2*Math.PI):P(T,b.x,b.y,Math.abs(te-le)*b.ovalScalar,Math.abs(ie-H)*b.ovalScalar,Math.PI/10*b.wobble,0,2*Math.PI);else if(b.shape==="star")for(var we=Math.PI/2*3,ft=4*b.scalar,ht=8*b.scalar,It=b.x,ut=b.y,en=5,St=Math.PI/en;en--;)It=b.x+Math.cos(we)*ht,ut=b.y+Math.sin(we)*ht,T.lineTo(It,ut),we+=St,It=b.x+Math.cos(we)*ft,ut=b.y+Math.sin(we)*ft,T.lineTo(It,ut),we+=St;else T.moveTo(Math.floor(b.x),Math.floor(b.y)),T.lineTo(Math.floor(b.wobbleX),Math.floor(H)),T.lineTo(Math.floor(te),Math.floor(ie)),T.lineTo(Math.floor(le),Math.floor(b.wobbleY));return T.closePath(),T.fill(),b.tick<b.totalTicks}function $(T,b,ee,le,H){var te=b.slice(),ie=T.getContext("2d"),re,ne,be=l(function($e){function xe(){re=ne=null,ie.clearRect(0,0,le.width,le.height),u.clear(),H(),$e()}function Le(){i&&!(le.width===r.width&&le.height===r.height)&&(le.width=T.width=r.width,le.height=T.height=r.height),!le.width&&!le.height&&(ee(T),le.width=T.width,le.height=T.height),ie.clearRect(0,0,le.width,le.height),te=te.filter(function(ze){return U(ie,ze)}),te.length?re=d.frame(Le):xe()}re=d.frame(Le),ne=xe});return{addFettis:function($e){return te=te.concat($e),be},canvas:T,promise:be,reset:function(){re&&d.cancel(re),ne&&ne()}}}function N(T,b){var ee=!T,le=!!p(b||{},"resize"),H=!1,te=p(b,"disableForReducedMotion",Boolean),ie=o&&!!p(b||{},"useWorker"),re=ie?f():null,ne=ee?y:E,be=T&&re?!!T.__confetti_initialized:!1,$e=typeof matchMedia=="function"&&matchMedia("(prefers-reduced-motion)").matches,xe;function Le(we,ft,ht){for(var It=p(we,"particleCount",m),ut=p(we,"angle",Number),en=p(we,"spread",Number),St=p(we,"startVelocity",Number),Un=p(we,"decay",Number),Bn=p(we,"gravity",Number),Hn=p(we,"drift",Number),O=p(we,"colors",w),Vn=p(we,"ticks",Number),Tt=p(we,"shapes"),At=p(we,"scalar"),_e=!!p(we,"flat"),Ut=C(we),Pe=It,Ue=[],M=T.width*Ut.x,v=T.height*Ut.y;Pe--;)Ue.push(L({x:M,y:v,angle:ut,spread:en,startVelocity:St,color:O[Pe%O.length],shape:Tt[S(0,Tt.length)],ticks:Vn,decay:Un,gravity:Bn,drift:Hn,scalar:At,flat:_e}));return xe?xe.addFettis(Ue):(xe=$(T,Ue,ne,ft,ht),xe.promise)}function ze(we){var ft=te||p(we,"disableForReducedMotion",Boolean),ht=p(we,"zIndex",Number);if(ft&&$e)return l(function(St){St()});ee&&xe?T=xe.canvas:ee&&!T&&(T=k(ht),document.body.appendChild(T)),le&&!be&&ne(T);var It={width:T.width,height:T.height};re&&!be&&re.init(T),be=!0,re&&(T.__confetti_initialized=!0);function ut(){if(re){var St={getBoundingClientRect:function(){if(!ee)return T.getBoundingClientRect()}};ne(St),re.postMessage({resize:{width:St.width,height:St.height}});return}It.width=It.height=null}function en(){xe=null,le&&(H=!1,e.removeEventListener("resize",ut)),ee&&T&&(document.body.contains(T)&&document.body.removeChild(T),T=null,be=!1)}return le&&!H&&(H=!0,e.addEventListener("resize",ut,!1)),re?re.fire(we,It,en):Le(we,It,en)}return ze.reset=function(){re&&re.reset(),xe&&xe.reset()},ze}var j;function Z(){return j||(j=N(null,{useWorker:!0,resize:!0})),j}function G(T,b,ee,le,H,te,ie){var re=new Path2D(T),ne=new Path2D;ne.addPath(re,new DOMMatrix(b));var be=new Path2D;return be.addPath(ne,new DOMMatrix([Math.cos(ie)*H,Math.sin(ie)*H,-Math.sin(ie)*te,Math.cos(ie)*te,ee,le])),be}function se(T){if(!s)throw new Error("path confetti are not supported in this browser");var b,ee;typeof T=="string"?b=T:(b=T.path,ee=T.matrix);var le=new Path2D(b),H=document.createElement("canvas"),te=H.getContext("2d");if(!ee){for(var ie=1e3,re=ie,ne=ie,be=0,$e=0,xe,Le,ze=0;ze<ie;ze+=2)for(var we=0;we<ie;we+=2)te.isPointInPath(le,ze,we,"nonzero")&&(re=Math.min(re,ze),ne=Math.min(ne,we),be=Math.max(be,ze),$e=Math.max($e,we));xe=be-re,Le=$e-ne;var ft=10,ht=Math.min(ft/xe,ft/Le);ee=[ht,0,0,ht,-Math.round(xe/2+re)*ht,-Math.round(Le/2+ne)*ht]}return{type:"path",path:b,matrix:ee}}function q(T){var b,ee=1,le="#000000",H='"Apple Color Emoji", "Segoe UI Emoji", "Segoe UI Symbol", "Noto Color Emoji", "EmojiOne Color", "Android Emoji", "Twemoji Mozilla", "system emoji", sans-serif';typeof T=="string"?b=T:(b=T.text,ee="scalar"in T?T.scalar:ee,H="fontFamily"in T?T.fontFamily:H,le="color"in T?T.color:le);var te=10*ee,ie=""+te+"px "+H,re=new OffscreenCanvas(te,te),ne=re.getContext("2d");ne.font=ie;var be=ne.measureText(b),$e=Math.ceil(be.actualBoundingBoxRight+be.actualBoundingBoxLeft),xe=Math.ceil(be.actualBoundingBoxAscent+be.actualBoundingBoxDescent),Le=2,ze=be.actualBoundingBoxLeft+Le,we=be.actualBoundingBoxAscent+Le;$e+=Le+Le,xe+=Le+Le,re=new OffscreenCanvas($e,xe),ne=re.getContext("2d"),ne.font=ie,ne.fillStyle=le,ne.fillText(b,ze,we);var ft=1/ee;return{type:"bitmap",bitmap:re.transferToImageBitmap(),matrix:[ft,0,0,ft,-$e*ft/2,-xe*ft/2]}}t.exports=function(){return Z().apply(this,arguments)},t.exports.reset=function(){Z().reset()},t.exports.create=N,t.exports.shapeFromPath=se,t.exports.shapeFromText=q})((function(){return typeof window<"u"?window:typeof self<"u"?self:this||{}})(),A0,!1);var Kl=A0.exports,EQ=A0.exports.create;function F3(n,e){if(n&1&&Di(0,"img",8),n&2){let t=e.$implicit;Ki("src",t)}}function k3(n,e){if(n&1&&(Kt(0,"div",2),Wd(1,F3,1,1,"img",8,jd),vn()),n&2){let t=hi();Zt(),$d(t.headerImage)}}function U3(n,e){n&1&&Di(0,"img",3)}function B3(n,e){if(n&1&&(Kt(0,"p",6),jn(1,"Read a fun fact:"),Di(2,"br"),Kt(3,"strong"),jn(4),vn()()),n&2){let t=hi();Zt(4),Ni(t.funFact)}}function H3(n,e){if(n&1&&(Kt(0,"p",9),jn(1),vn()),n&2){let t=hi().$implicit;Zt(),Ni(t.text)}}function V3(n,e){if(n&1&&(Kt(0,"a",11),Di(1,"img",12),vn()),n&2){let t=hi(2).$implicit;Ki("href",t.href,Ld),Zt(),Ki("src",t.src)("alt",t.alt)}}function z3(n,e){if(n&1&&Di(0,"img",12),n&2){let t=hi(2).$implicit;Ki("src",t.src)("alt",t.alt)}}function G3(n,e){if(n&1&&Er(0,V3,2,3,"a",11)(1,z3,1,2,"img",12),n&2){let t=hi().$implicit;Mr(t.href?0:1)}}function j3(n,e){if(n&1&&(Kt(0,"a",10),jn(1),vn()),n&2){let t=hi().$implicit;Ki("href",t.href,Ld),Zt(),Ni(t.label)}}function W3(n,e){if(n&1&&Er(0,H3,2,1,"p",9)(1,G3,2,1)(2,j3,2,2,"a",10),n&2){let t,i=e.$implicit;Mr((t=i.type)==="text"?0:t==="image"?1:t==="link"?2:-1)}}function $3(n,e){if(n&1){let t=ty();Kt(0,"div",0)(1,"section",1),Er(2,k3,3,0,"div",2)(3,U3,1,0,"img",3),Kt(4,"h2",4),jn(5),vn(),Kt(6,"p",5),jn(7),vn(),Er(8,B3,5,1,"p",6),Wd(9,W3,3,1,null,null,jd),Kt(11,"button",7),Ys("click",function(){Qu(t);let r=hi();return ed(r.gameState.dismissCard())}),jn(12,"Continue"),vn()()()}if(n&2){let t=e;Zt(),Xs("jackpot",t.kind==="jackpot")("no-win",t.kind==="message")("has-hero",t.headerImage),Zt(),Mr(t.headerImage?2:3),Zt(3),Ni(t.title),Zt(2),Ni(t.message),Zt(),Mr(t.funFact?8:-1),Zt(),$d(t.blocks)}}var q3={particleCount:90,spread:70,origin:{y:.6}},Y3={particleCount:220,spread:120,startVelocity:55,origin:{y:.55}},X3=[300,900,1500,2100,2800,3500,4300],Mp=class n{gameState=oe(_o);sound=oe(xo);ngZone=oe($t);timers=[];constructor(){dd(()=>{let e=this.gameState.activeCard();this.clearTimers(),e&&this.celebrate(e)})}ngOnDestroy(){this.clearTimers(),this.ngZone.runOutsideAngular(()=>Kl.reset())}celebrate(e){if(e.kind==="message"){this.sound.noWin();return}if(e.kind==="win"){this.sound.win(),this.ngZone.runOutsideAngular(()=>{Kl(q3)});return}this.sound.jackpot(),this.ngZone.runOutsideAngular(()=>{Kl(Y3);for(let t of X3)this.launchFirework(t)})}launchFirework(e){this.timers.push(setTimeout(()=>this.sound.firework(),e)),this.timers.push(setTimeout(()=>{Kl({particleCount:110,spread:360,startVelocity:32,ticks:90,origin:{x:.15+Math.random()*.7,y:.1+Math.random()*.35}})},e+this.sound.fireworkBurstDelayMs))}clearTimers(){this.timers.forEach(clearTimeout),this.timers=[]}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=Sr({type:n,selectors:[["app-outcome-modal"]],decls:1,vars:1,consts:[[1,"backdrop"],["role","dialog","aria-modal","true","aria-labelledby","outcome-title",1,"scroll"],[2,"display","flex","flex-wrap","wrap","justify-content","center"],["src","assets/prizes/sebastian-no-win.png","alt","Sebastian Rayyan",1,"baby-hero"],["id","outcome-title",1,"title"],[1,"message"],[1,"fun-fact"],["type","button",1,"continue",3,"click"],["alt","",1,"hero",3,"src"],[1,"block-text"],["target","_blank","rel","noopener noreferrer",1,"block-link",3,"href"],["target","_blank","rel","noopener noreferrer",1,"block-image-link",3,"href"],[1,"block-image",3,"src","alt"]],template:function(t,i){if(t&1&&Er(0,$3,13,10,"div",0),t&2){let r;Mr((r=i.gameState.activeCard())?0:-1,r)}},styles:['.backdrop[_ngcontent-%COMP%]{position:fixed;inset:0;z-index:1000;display:grid;place-items:center;padding:16px;background:radial-gradient(circle at 12% 18%,rgb(255 255 255 / .75) 0 2px,transparent 3px),radial-gradient(circle at 88% 28%,rgb(255 255 255 / .55) 0 1.5px,transparent 3px),radial-gradient(circle at 72% 82%,rgb(255 255 255 / .45) 0 2px,transparent 3px),#051912b8;font-family:Trebuchet MS,system-ui,-apple-system,sans-serif}.scroll[_ngcontent-%COMP%]{position:relative;width:min(100%,340px);padding:34px 22px 20px;border-radius:14px;background:linear-gradient(90deg,#f3e2b4,#fcf2d4 20% 80%,#f3e2b4);border-top:10px solid #e2c98a;border-bottom:10px solid #e2c98a;color:#3a2a12;text-align:center;box-shadow:0 16px 40px #00000073}.scroll.no-win[_ngcontent-%COMP%]{border:3px solid #c9a85a;border-top:12px solid #b91f32;border-bottom:12px solid #18733c;box-shadow:0 0 0 5px #ffffff24,0 16px 40px #00000073,inset 0 0 24px #ebc67047;animation:_ngcontent-%COMP%_pop .25s ease-out}.scroll.jackpot[_ngcontent-%COMP%]{background:linear-gradient(90deg,#ffd95a,#fff3b0 20% 80%,#ffd95a);box-shadow:0 0 40px #ffc933cc,0 16px 40px #00000073}.baby-hero[_ngcontent-%COMP%]{position:relative;z-index:2;display:block;height:180px;max-width:82%;margin:-98px auto 2px;object-fit:contain;filter:drop-shadow(0 8px 8px rgb(47 36 20 / .38));animation:_ngcontent-%COMP%_baby-arrive .55s cubic-bezier(.16,1.25,.42,1)}.scroll[_ngcontent-%COMP%]:not(.has-hero){margin-top:70px;overflow:visible}.scroll[_ngcontent-%COMP%]:not(.has-hero):before, .scroll[_ngcontent-%COMP%]:not(.has-hero):after{content:"\\2744";position:absolute;top:8px;color:#d4ebea;font-size:1.35rem;text-shadow:0 1px 2px #8da8a4}.scroll[_ngcontent-%COMP%]:not(.has-hero):before{left:12px}.scroll[_ngcontent-%COMP%]:not(.has-hero):after{right:12px}.title[_ngcontent-%COMP%]{margin:0 0 8px;font-size:1.4rem}.message[_ngcontent-%COMP%]{margin:0 0 12px;font-size:1.1rem;line-height:1.35}.fun-fact[_ngcontent-%COMP%]{margin:0 0 14px;font-size:1.05rem;line-height:1.35}.scroll.has-hero[_ngcontent-%COMP%]{margin-top:90px}.hero[_ngcontent-%COMP%]{display:block;height:150px;max-width:70%;margin:-112px auto 6px;object-fit:contain;filter:drop-shadow(0 6px 6px rgb(0 0 0 / .35))}.block-text[_ngcontent-%COMP%]{margin:0 0 12px;font-size:1.05rem;line-height:1.35}.block-image-link[_ngcontent-%COMP%]{display:block;margin:0 0 12px}.block-image[_ngcontent-%COMP%]{display:block;max-width:100%;max-height:180px;margin:0 auto 12px;border-radius:10px;object-fit:contain}.block-image-link[_ngcontent-%COMP%]   .block-image[_ngcontent-%COMP%]{margin-bottom:0}.block-link[_ngcontent-%COMP%]{display:block;margin:0 0 12px;padding:12px 16px;border-radius:14px;background:#d7263d;color:#fff;font-size:1.15rem;font-weight:700;text-decoration:none}.continue[_ngcontent-%COMP%]{display:block;width:100%;min-height:48px;border:0;border-radius:14px;background:#1f7a3d;color:#fff;font-family:inherit;font-size:1.15rem;font-weight:700;cursor:pointer}.continue[_ngcontent-%COMP%]:active{filter:brightness(.9)}@media(orientation:landscape){.backdrop[_ngcontent-%COMP%]{place-items:center end;padding-right:4%;background:transparent;pointer-events:none}.scroll[_ngcontent-%COMP%]{pointer-events:auto}}@keyframes _ngcontent-%COMP%_baby-arrive{0%{opacity:0;transform:translateY(25px) scale(.7) rotate(-4deg)}70%{opacity:1;transform:translateY(-5px) scale(1.05) rotate(2deg)}to{opacity:1;transform:translateY(0) scale(1) rotate(0)}}@keyframes _ngcontent-%COMP%_pop{0%{opacity:0;transform:scale(.85)}to{opacity:1;transform:scale(1)}}']})};var bp=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=Sr({type:n,selectors:[["app-root"]],decls:2,vars:0,template:function(t,i){t&1&&qs(0,"app-game-board")(1,"app-outcome-modal")},dependencies:[Ep,Mp],encapsulation:2})};xy(bp,ub).catch(n=>console.error(n));
