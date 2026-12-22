import { chromium } from "playwright-core"
import { randomUUID } from "node:crypto"
import assert from "node:assert/strict"

const url = process.env.WEB_URL || "http://127.0.0.1:57880"
const browser = await chromium.launch(process.env.CHROMIUM_PATH ?
  {executablePath:process.env.CHROMIUM_PATH} : {channel:"msedge"})
const page = await browser.newPage({viewport:{width:1360,height:880}})
const errors = []
page.on("pageerror", e=>errors.push(e.message))
const button = name=>page.getByRole("button",{name,exact:true})
const text = value=>page.getByText(value,{exact:true})
const username = "ui_"+randomUUID()
const password = randomUUID()
async function auth(user,register=true) {
  if(register) await button("没有账号？注册").click()
  await page.locator("[name=username]").fill(user)
  await page.locator("[name=password]").fill(password)
  await button(register?"注册并登录":"登录").click()
  await button("新建对话").waitFor()
}
async function send(value) {
  await page.getByLabel("消息",{exact:true}).fill(value)
  await button("发送").click()
}
async function answer(result) {
  await page.locator("article.assistant p").getByText(result,{exact:true}).waitFor()
}
try {
  await page.goto(url)
  await auth(username)
  await send("calculate")
  await answer("Results: 5, 30")
  await button("执行记录").click()
  await page.locator("dialog summary").filter({hasText:"工具"}).first().waitFor()
  assert.equal(await page.locator("dialog summary").filter({hasText:"工具"}).count(),2)
  await button("关闭").click()
  await send("followup")
  await answer("Echo: followup")
  await button("新建对话").click()
  await send("slow live")
  await page.locator(".live").getByText("Echo:",{exact:true}).waitFor()
  assert.equal(await button("发送").isDisabled(),true)
  await answer("Echo: slow live")
  await page.route("**/events",route=>route.abort())
  await send("slow fallback")
  await text("实时连接中断，正在轮询").waitFor()
  await answer("Echo: slow fallback")
  await page.unroute("**/events")
  const prompt = "interrupted "+randomUUID()
  await send(prompt)
  await button("重试").click()
  await answer("Echo: "+prompt)
  await button("calculate").click()
  await answer("Echo: followup")
  await page.reload()
  await button("calculate").click()
  await answer("Results: 5, 30")
  await button("退出登录").click()
  await auth("ui_"+randomUUID())
  await text("发送第一条消息后保存在这里").waitFor()
  assert.equal(await button("calculate").count(),0)
  await button("退出登录").click()
  await auth(username,false)
  await button("calculate").click()
  await answer("Echo: followup")
  await page.setViewportSize({width:390,height:844})
  await button("切换侧栏").click()
  await button("slow live").click()
  await answer("Echo: "+prompt)
  assert.deepEqual(errors,[])
  console.log("Browser E2E passed",url)
} catch (error) {
  console.error((await page.locator("body").innerText()).slice(-600))
  throw error
} finally { await browser.close() }
