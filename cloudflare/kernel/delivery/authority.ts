// 0065/0069 bounded admission for active/UNKNOWN tenant scope authority.
// No TTL, eviction or caller-side timeout is quiescence. Active and UNKNOWN
// entries retain their peak charge until confirmed terminal release after
// serialized tenant-side quiescence.
export const TENANT_AUTHORITY_COUNT = 4096;
const TENANT_BYTES = 16 * 1024 * 1024;
const ISOLATE_COUNT = 16_384;
const ISOLATE_BYTES = 32 * 1024 * 1024;
const owners = new Set<WeakRef<AuthorityAdmission>>();
let count = 0, bytes = 0;
export const authorityPressure = () => ({count,bytes});
export class DeliveryAdmissionError extends Error {
 readonly code = 'GONVEX_DELIVERY_ADMISSION';
 constructor(){super('tenant subscription authority admission exhausted; retry');}
}
/** X17m: the session's admitted Member differs from the tenant's current row (refused at attach; the hand-off was sent). */
export class MemberAccessChangedError extends Error {
 readonly code = 'GONVEX_MEMBER_ACCESS_CHANGED';
 constructor(){super('tenant membership changed; authenticate again');}
}
export class AuthorityAdmission {
 private readonly entries = new Map<string,number>();
 private readonly owner = new WeakRef(this);
 private retained = 0;
 private sweep():void {
  count=0;bytes=0;
  for(const ref of owners){const live=ref.deref();if(!live)owners.delete(ref);else{count+=live.entries.size;bytes+=live.retained;}}
 }
 has(id:string):boolean { return this.entries.has(id); }
 stats():{count:number;bytes:number} { return {count:this.entries.size,bytes:this.retained}; }
 set(id:string,estimate:number):void {
  const previous=this.entries.get(id)??0;
  // Do not release estimated in-flight/deferred copies just because their
  // connection was dropped. UNKNOWN entries retain their peak charge.
  if(previous>=estimate)return;
  const additional=estimate-previous, fresh=previous===0;
  if(count+Number(fresh)>ISOLATE_COUNT||bytes+additional>ISOLATE_BYTES)this.sweep();
  if((fresh&&this.entries.size>=TENANT_AUTHORITY_COUNT)||this.retained+additional>TENANT_BYTES
   ||count+Number(fresh)>ISOLATE_COUNT||bytes+additional>ISOLATE_BYTES)throw new DeliveryAdmissionError();
  this.entries.set(id,estimate);this.retained+=additional;
  count+=Number(fresh);bytes+=additional;owners.add(this.owner);
 }
 /** Releases a confirmed-terminal, quiescent connection's authority charge. */
 release(id:string):boolean {
  const previous=this.entries.get(id);
  if(previous===undefined)return false;
  this.entries.delete(id);
  this.retained-=previous;
  count=Math.max(0,count-1);
  bytes=Math.max(0,bytes-previous);
  if(this.entries.size===0)owners.delete(this.owner);
  return true;
 }
}
