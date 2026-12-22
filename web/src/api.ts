export type Owner = {id: string; username: string}
export type Chat = {id:string; title:string; version:number}
export type Run = {
  id:string; attempt:number; status:string; recovery_count?:number
  result?:{text:string}; error?:{code:string;message:string}
}
export type Message = Pick<Run,"status"|"error"> & {
  seq:number; role:"assistant"|"user"; content:string; run_id:string; original_run_id:string
}
export type Step = {
  id:string; seq:number; attempt:number; round:number; kind:"tool"|"model"; status:string
  call_id?:string; name:string; request:unknown; result?:{text?:string;data?:unknown}; error?:unknown
}

export class ApiError extends Error {
  status: number
  constructor(status:number, message:string) {
    super(message)
    this.status = status
  }
}

export function explain(error:unknown) {
  return error instanceof ApiError ? error.message : "网络连接失败，请稍后重试"
}

export async function api<T>(path:string, body?:unknown, headers:Record<string,string>={}):Promise<T> {
  const res = await fetch("/api"+path, {
    method: body === undefined ? "GET" : "POST",
    headers: body === undefined ? {} : {"Content-Type":"application/json","X-CSRF-Protection":"1",...headers},
    body: JSON.stringify(body), cache:"no-store", signal:AbortSignal.timeout(20000)
  })
  if (res.status === 204) return undefined as T
  if (res.ok) return res.json()
  const auth = path.startsWith("/auth/")
  if (res.status === 401 && !auth) window.dispatchEvent(new Event("session-lost"))
  const reasons:Record<number,string> = {
    401:"用户名或密码不正确",403:"访问被拒绝，请重新登录",404:"找不到这条记录",
    409: auth ? "该用户名已被注册" : "对话状态已变化，请查看最新消息",
    422: auth ? "请检查用户名和密码格式" : "消息过长或格式不正确，请缩短后重试",
    429: auth ? "操作频繁，请稍后重试" : "已达到资源上限，请稍后重试"
  }
  throw new ApiError(res.status, reasons[res.status] || "服务暂不可用，请稍后重试")
}

export async function steps(id:string) {
  const rows:Step[] = []
  while (true) {
    const page = await api<Step[]>("/runs/"+id+"/steps?limit=100&offset="+rows.length)
    rows.push(...page)
    if (page.length < 100) return rows
  }
}
