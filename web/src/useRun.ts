import { useEffect, useState } from "react"
import { api, steps, type Step, type Run } from "./api"
import { advance, initial, finished } from "./progress"

const channels = ["model.text_delta","model.completed","model.retrying","tool.requested",
  "tool.completed","tool.failed","run.status_changed","run.recovered","run.failed","run.completed"]

export function useRun(id:string, onFinish:()=>void) {
  const [progress, setProgress] = useState(initial)
  const [record,setRecord] = useState<Run>()
  const [rows,setRows] = useState<Step[]>([])
  const [fallback,setFallback] = useState(false)
  useEffect(()=>{
    let closed = false, polling = false
    let source:EventSource
    let reconnect:number | undefined
    const seen = new Set<string>()
    const timer = window.setInterval(poll,1500)

    function stop() {
      closed = true
      clearInterval(timer)
      clearTimeout(reconnect)
      source?.close()
    }
    async function poll() {
      if (closed || polling) return
      polling = true
      try {
        const run = await api<Run>("/runs/"+id)
        if (closed) return
        setRecord(run)
        setProgress(old=>old.attempt < run.attempt ? {...initial,attempt:run.attempt} : old)
        if (finished(run.status)) {
          stop()
          onFinish()
          return
        }
        const trace = await steps(id)
        if (!closed) setRows(trace)
      } catch {
        if (!closed) setFallback(true)
      } finally { polling = false }
    }
    function connect() {
      source = new EventSource("/api/runs/"+id+"/events")
      source.onopen = ()=>setFallback(false)
      source.onerror = ()=>{
        if (closed) return
        setFallback(true)
        void poll()
        // Browser resumes with Last-Event-ID. HTTP 503 closes it permanently,
        // so a new source may replay old frames from the beginning.
        if (source.readyState === EventSource.CLOSED) reconnect = window.setTimeout(connect,3000)
      }
      source.addEventListener("stream.unavailable",()=>{setFallback(true); void poll()})
      source.addEventListener("stream.reset",()=>{
        seen.clear()
        setProgress(old=>({...initial,attempt:old.attempt}))
        void poll()
      })
      for (const channel of channels) source.addEventListener(channel,event=>{
        const {lastEventId,data} = event as MessageEvent
        if (lastEventId && seen.has(lastEventId)) return
        if (lastEventId) seen.add(lastEventId)
        const frame = JSON.parse(data)
        setProgress(old=>advance(old,frame))
        if (channel.startsWith("run.")) void poll()
      })
    }
    connect()
    void poll()
    return stop
  },[id,onFinish])
  return {progress,record,rows,fallback}
}
