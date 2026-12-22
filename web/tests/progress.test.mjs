import {test} from "node:test"
import assert from "node:assert/strict"
import {advance,initial,reconstruct,finished} from "../src/progress.ts"

const delta = (attempt,round,text)=>({type:"model.text_delta", attempt, data:{round,text}})
test("discard stale attempts and separate intermediate and final text",()=>{
  const state = [delta(1,1,"draft"),delta(2,2,"a"),delta(1,3,"stale"),delta(2,2,"b"),delta(2,1,"old")]
    .reduce(advance,initial)
  assert.equal(state.text,"ab")
  assert.equal(state.attempt,2)
})
test("checkpoint reconstruction deduplicates tools by logical call and round",()=>{
  const live = advance(initial,{attempt:2,type:"tool.requested",data:{round:1,call_id:"add",name:"add"}})
  const trace = [
    {kind:"model",round:1,status:"succeeded",result:{text:"Calculating"}},
    {kind:"tool",name:"add",round:1,call_id:"add",status:"succeeded",result:{data:3}},
    {kind:"tool",name:"add",round:2,call_id:"add",status:"succeeded",result:{data:4}}
  ]
  assert.deepEqual(reconstruct(advance(live,delta(2,3,"done")),trace),{
    models:{1:"Calculating",3:"done"},tools:{"1/add":"add · 3","2/add":"add · 4"}
  })
})
test("blocked and retrying tasks keep the composer locked",()=>{
  for(const state of ["queued","running","blocked","retrying"]) assert.equal(finished(state),false)
  for(const state of ["failed","succeeded"]) assert.equal(finished(state),true)
})
test("persisted model text corrects partial replay",()=>{
  const live = advance(initial,delta(1,1,"artial"))
  const {models} = reconstruct(live,[{kind:"model",round:1,status:"succeeded",result:{text:"complete"}}])
  assert.deepEqual(models,{1:"complete"})
})
