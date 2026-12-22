import { useCallback, useEffect, useRef, useState, type FormEvent } from "react"
import { createRoot } from "react-dom/client"
import { ArrowRight, ArrowUp, Plus, RotateCcw, MessageSquare, LogOut, PanelLeft, X,
  Activity, Sparkles, ChevronRight, Calculator, PenLine, Layers } from "lucide-react"
import { api, explain, steps, ApiError, type Owner, type Step, type Chat, type Message } from "./api"
import { finished, statuses, reconstruct } from "./progress"
import { useRun } from "./useRun"
import "./style.css"

function Mark() {
  return <svg viewBox="0 0 100 100" className="mark" aria-hidden="true">
    {Array.from({length:10},(_,i)=><ellipse key={i} cx="50" cy="31" rx="11" ry="27"
      fill="none" stroke="currentColor" strokeWidth="4" transform={"rotate("+36*i+" 50 50)"}/>)}
  </svg>
}

function Brand() {
  return <strong className="brand"><Mark/> Agent Platform</strong>
}

function Login({onLogin}:{onLogin:(user:Owner)=>void}) {
  const [register,setRegister] = useState(false)
  const [busy,setBusy] = useState(false)
  const [error,setError] = useState("")
  async function submit(event:FormEvent<HTMLFormElement>) {
    event.preventDefault()
    setBusy(true)
    setError("")
    const body = Object.fromEntries(new FormData(event.currentTarget))
    try { onLogin(await api<Owner>(register?"/auth/register":"/auth/login",body)) }
    catch (e) { setError(explain(e)) }
    finally { setBusy(false) }
  }
  return <main className="login">
    <section className="cover">
      <Brand/>
      <svg className="mesh" viewBox="-300 -300 600 600" aria-hidden="true">
        {Array.from({length:90},(_,i)=><ellipse key={i} rx="249" ry="110" fill="none"
          stroke="currentColor" strokeWidth="1.15" transform={"rotate("+i*2+") translate("+25*Math.sin(i*Math.PI/15)+" 0)"}/>)}
      </svg>
      <div><small>01　/　AGENT WORKSPACE</small><h1>与智能体一起工作</h1>
      <p>随时接续对话，查看每一步工具调用与执行结果。</p></div>
    </section>
    <form onSubmit={submit}>
      <Brand/>
      <h1>{register?"创建账号":"欢迎回来"}</h1>
      <p>{register?"注册后即可开始第一次对话":"登录你的对话工作台"}</p>
      <label>用户名<input name="username" required autoComplete="username" minLength={3} maxLength={64}
        placeholder={register?"3–64 位，中英文、数字或 . _ -":"请输入用户名"}/></label>
      <label>密码<input name="password" required type="password" minLength={8} maxLength={128}
        autoComplete={register?"new-password":"current-password"} placeholder="至少 8 位"/></label>
      {error && <p role="alert">{error}</p>}
      <button className="primary" disabled={busy}>{register?"注册并登录":"登录"}<ArrowRight/></button>
      <button type="button" disabled={busy} onClick={()=>{setRegister(!register);setError("")}}>
        {register?"已有账号？登录":"没有账号？注册"}</button>
    </form>
  </main>
}

function Trace({id,close}:{id:string;close:()=>void}) {
  const ref = useRef<HTMLDialogElement>(null)
  const [rows,setRows] = useState<Step[]>()
  const [error,setError] = useState("")
  useEffect(()=>{
    ref.current?.showModal()
    steps(id).then(setRows).catch(e=>setError(explain(e)))
  },[id])
  return <dialog ref={ref} onClose={close}>
    <header><h2>执行记录</h2><button aria-label="关闭" onClick={close}><X/></button></header>
    <p className="mono">Run　{id}</p>
    {error || (!rows ? "正在读取…" : !rows.length ? "尚无执行步骤" : rows.map(row=>
      <details key={row.id}>
        <summary><ChevronRight/>第 {row.round} 轮 · {row.kind==="model"?"模型":"工具"} {row.name}
          <small>尝试 {row.attempt} · {statuses[row.status] || row.status}</small></summary>
        <pre>{JSON.stringify(row,null,2)}</pre>
      </details>))}
  </dialog>
}

function Live({id,done}:{id:string;done:()=>void}) {
  const {progress,record,rows,fallback} = useRun(id,done)
  const {models,tools} = reconstruct(progress,rows)
  const blocked = record?.status === "blocked"
  return <article className="live">
    <strong><Mark/>{statuses[record?.status || "queued"]}
      {progress.round>0 && !blocked && " · 第 "+progress.round+" 轮 · "+progress.stage}</strong>
    {fallback && <small>实时连接中断，正在轮询</small>}
    {!!record?.recovery_count && <small>已从检查点恢复 {record.recovery_count} 次</small>}
    {blocked && <p>{record.error?.code==="quota_exhausted"?"额度不足，补充后自动继续":"等待外部条件恢复"}</p>}
    {Object.entries(tools).map(([key,value])=><div key={key} className="tool"><Calculator/>{value}</div>)}
    {Object.entries(models).map(([key,text])=><p key={key}>{text}</p>)}

  </article>
}

const prompts = [
  [Calculator,"调用工具","请并行计算 128 + 56 和 72 + 39，并说明结果。"],
  [PenLine,"起草文案","帮我写一封简洁的项目进度邮件。"],
  [Layers,"拆解任务","如何把一个产品想法拆解成一周开发计划？"]
] as const

function Thread({chat,created}:{chat?:Chat;created:(c:Chat)=>void}) {
  const [draft,setDraft] = useState("")
  const [messages,setMessages] = useState<Message[]>([])
  const [trace,setTrace] = useState("")
  const [error,setError] = useState("")
  const [loading,setLoading] = useState(!!chat)
  const [busy,setBusy] = useState(false)
  const [refresh,setRefresh] = useState(0)
  const input = useRef<HTMLTextAreaElement>(null)
  const list = useRef<HTMLDivElement>(null)
  const follow = useRef(true)
  const retryKey = useRef("")
  const last = messages.at(-1)
  const active = last && !finished(last.status) ? last.run_id : ""
  const disabled = busy || loading || !!active
  const path = "/conversations/"+chat?.id
  const reload = useCallback(()=>setRefresh(n=>n+1),[])

  useEffect(()=>{
    if (!chat) return
    let stale = false
    setLoading(true)
    async function load() {
      const current = await api<Chat>(path)
      const offset = Math.max(0,current.version-50)
      const rows = await api<Message[]>(path+"/messages?limit=100&offset="+offset)
      if (!stale) {
        setMessages(previous=>[...previous.filter(m=>m.seq<=offset),...rows])
        retryKey.current = ""
      }
    }
    load().catch(e=>{if(!stale)setError(explain(e))}).finally(()=>{if(!stale)setLoading(false)})
    return ()=>{stale=true}
  },[chat,path,refresh])

  useEffect(()=>{
    const el = list.current!
    const scroll = ()=>{ if (follow.current) el.scrollTop=el.scrollHeight }
    const observer = new ResizeObserver(scroll)
    observer.observe(el.firstElementChild!)
    return ()=>observer.disconnect()
  },[])

  async function older() {
    setBusy(true)
    const count = messages[0].seq-1
    try {
      const rows = await api<Message[]>(path+"/messages?limit="+Math.min(count,50)+"&offset="+Math.max(count-50,0))
      follow.current=false
      setMessages(current=>[...rows,...current.filter(m=>m.seq>count)])
    } catch(e){setError(explain(e))} finally {setBusy(false)}
  }

  async function send(retry=false) {
    if (disabled || (!retry && !draft.trim())) return
    setError("")
    setBusy(true)
    follow.current=true
    let room = chat
    try {
      room ??= await api<Chat>("/conversations",{title:[...draft.trim()].slice(0,40).join("")})
      if (retry && last) {
        retryKey.current ||= crypto.randomUUID()
        await api("/runs/"+last.run_id+"/retry",{},{"Idempotency-Key":retryKey.current})
      } else {
        await api("/conversations/"+room.id+"/runs",{content:draft.trim()})
        setDraft("")
      }
      if (!chat) created(room)
      reload()
    } catch (e) {
      setError(explain(e))
      if (!chat && room) created(room)
      if (chat && e instanceof ApiError && e.status===409) reload()
    } finally {setBusy(false)}
  }
  return <>
    <div className="scroll" ref={list} onScroll={e=>{
      const el=e.currentTarget
      follow.current=el.scrollTop+el.clientHeight>=el.scrollHeight-60
    }}>
      <section className="thread">
        {!messages.length && !loading && <div className="welcome">
          <Mark/><h1>今天想一起完成什么？</h1>
          <p>提出问题，或选择一个起点。</p>
          <div>{prompts.map(([Icon,label,text])=><button key={label} onClick={()=>{
            setDraft(text);input.current?.focus()
          }}><Icon/>{label}</button>)}</div>
        </div>}
        {messages[0]?.seq>1 && <button disabled={busy} onClick={older}>加载更早的消息</button>}
        {messages.map(m=><article key={m.seq} className={m.role}>
          {m.role==="assistant" && <strong><Mark/>Agent</strong>}
          <p>{m.content}</p>
          {(m.role==="assistant" || m.status==="failed") && <div className="actions">
            {m.status==="failed" && <small>执行失败 · {m.error?.code}</small>}
            <button onClick={()=>setTrace(m.run_id)}><Activity/>执行记录</button>
            {last===m && m.status==="failed" && <button disabled={disabled} onClick={()=>send(true)}><RotateCcw/>重试</button>}
          </div>}
          {m.role==="user" && m.run_id!==m.original_run_id &&
            <button onClick={()=>setTrace(m.original_run_id)}>查看最初尝试</button>}
        </article>)}
        {active && <Live key={active} id={active} done={reload}/>}
        {loading && <small>正在同步消息…</small>}
      </section>
    </div>
    <footer>
      {error && <div role="alert">{error}
        {chat && <button onClick={()=>{setError("");reload()}}>刷新</button>}</div>}
      <form className="composer" onSubmit={e=>{e.preventDefault();void send()}}>
        <textarea rows={3} ref={input} value={draft} onChange={e=>setDraft(e.target.value)}
          placeholder={active?"当前任务结束后可继续发送":"给 Agent 发送消息…"} aria-label="消息"
          onKeyDown={e=>{
            if (e.key==="Enter" && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault();void send() }
          }}/>
        <div><span><Sparkles/> 通用助手</span><small>Shift + Enter 换行</small>
          <button className="primary" aria-label="发送" disabled={disabled || !draft.trim()}><ArrowUp/></button></div>
      </form>
    </footer>
    {trace && <Trace id={trace} close={()=>setTrace("")}/>}
  </>
}

function Workspace({owner,logout}:{owner:Owner;logout:()=>void}) {
  const [chats,setChats] = useState<Chat[]>([])
  const [chat,setChat] = useState<Chat>()
  const [more,setMore] = useState(true)
  const [error,setError] = useState("")
  const [open,setOpen] = useState(false)
  const [serial,setSerial] = useState(0)
  const current = useRef(0)

  async function page(offset:number) {
    try {
      const rows = await api<Chat[]>("/conversations?limit=50&offset="+offset)
      setChats(prev=>[...new Map([...prev,...rows].map(row=>[row.id,row])).values()])
      setMore(rows.length===50)
    } catch(e){setError(explain(e))}
  }
  useEffect(()=>{void page(0)},[])
  function select(c?:Chat) {
    setChat(c)
    setSerial(++current.current)
    setOpen(false)
  }
  return <main className={"workspace"+(open?" open":"")}>
    {open && <button className="shade" aria-label="收起" onClick={()=>setOpen(false)}/>}
    <aside>
      <Brand/>
      <button className="primary" onClick={()=>select()}><Plus/>新建对话</button>
      <small>历史对话</small>
      <nav>
        {chats.map(c=><button key={c.id} className={c.id===chat?.id?"selected":""}
          onClick={()=>select(c)}><MessageSquare/><span>{c.title}</span></button>)}
        {more && <button onClick={()=>page(chats.length)}>加载更多</button>}
        {!more && !chats.length && <small>发送第一条消息后保存在这里</small>}
      </nav>
      {error && <p role="alert">{error}</p>}
      <div className="profile"><b>{owner.username[0]}</b><span>{owner.username}</span>
        <button aria-label="退出登录" onClick={()=>api("/auth/logout",{}).then(logout).catch(e=>setError(explain(e)))}><LogOut/></button>
      </div>
    </aside>
    <section className="room">
      <header><button aria-label="切换侧栏" onClick={()=>setOpen(!open)}><PanelLeft/></button>
        <h2>{chat?.title || "新对话"}</h2>
        <button aria-label="开始新对话" onClick={()=>select()}><Plus/></button>
      </header>
      <Thread key={serial} chat={chat} created={c=>{setChats(prev=>[c,...prev]);if(serial===current.current)setChat(c)}}/>
    </section>
  </main>
}

function App() {
  const [owner,setOwner] = useState<Owner|null>()
  useEffect(()=>{
    const clear=()=>setOwner(null)
    const check=()=>api<Owner>("/auth/me").then(setOwner).catch(clear)
    void check()
    window.addEventListener("session-lost",clear)
    window.addEventListener("focus",check)
    return ()=>{window.removeEventListener("session-lost",clear);window.removeEventListener("focus",check)}
  },[])
  if (owner===undefined) return null
  return owner?<Workspace key={owner.id} owner={owner} logout={()=>setOwner(null)}/>:<Login onLogin={setOwner}/>
}
createRoot(document.getElementById("root")!).render(<App/>)
