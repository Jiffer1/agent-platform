import type { Step } from "./api"

export const statuses:Record<string,string> = {
  queued:"排队中", running:"执行中", blocked:"等待恢复", retrying:"等待重试",
  succeeded:"已完成", failed:"执行失败"
}

export type Frame = {
  type:string; attempt:number
  data:{round:number; text:string; call_id:string; name:string; result:unknown; code:string; retry:number}
}
export type Progress = {
  attempt:number; round:number; text:string; stage:string; tools:Record<string,string>
}
export const initial:Progress = {attempt:0, round:0, text:"", stage:"", tools:{}}
export const finished = (status:string) => status === "failed" || status === "succeeded"
const toolKey = (round:number, id:string) => round+"/"+id

export function advance(previous:Progress, frame:Frame):Progress {
  const {type, attempt, data} = frame
  if (attempt < previous.attempt) return previous
  let next = attempt > previous.attempt ? {...initial,attempt} : previous
  if (!data.round || data.round < next.round) return next
  if (data.round > next.round) next = {...next, round:data.round, text:""}
  if (type === "model.text_delta") return {...next, text:next.text+data.text, stage:"正在生成"}
  if (type === "model.retrying") return {...next, stage:"模型重试 · "+data.retry}
  if (type === "model.completed") return {...next, stage:"模型已返回"}
  if (type.startsWith("tool.")) {
    const label = type === "tool.requested" ? "正在调用" :
      type === "tool.failed" ? data.code : JSON.stringify(data.result) ?? "完成"
    return {...next, stage:"工具调用", tools:{...next.tools,[toolKey(data.round,data.call_id)]:data.name+" · "+label}}
  }
  return next
}

// Persisted steps take precedence over partial events, even across worker attempts.
export function reconstruct(live:Progress, rows:Step[]) {
  const tools = {...live.tools}
  const models:Record<number,string> = {}
  for (const row of rows) {
    if (row.status === "running") continue
    if (row.kind === "tool" && row.call_id) {
      tools[toolKey(row.round,row.call_id)] = row.name+" · "+(row.status === "failed" ?
        "调用失败" : JSON.stringify(row.result?.data) ?? "完成")
    }
    if (row.kind === "model" && row.result?.text) models[row.round] = row.result.text
  }
  if (live.text) models[live.round] ??= live.text
  return {tools,models}
}
