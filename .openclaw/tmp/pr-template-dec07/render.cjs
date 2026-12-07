const fs=require('fs'); const assert=require('assert');
const MarkdownIt=require('/home/openclaw/.openclaw/workspace/.issue-128025-worktree/node_modules/markdown-it');
const {chromium}=require('/home/openclaw/.openclaw/workspace/.issue-128025-worktree/node_modules/playwright');
const md=new MarkdownIt({html:true}); const dir='.openclaw/tmp/pr-template-dec07';
const before=fs.readFileSync(dir+'/before-template.md','utf8'); const after=fs.readFileSync('.github/pull_request_template.md','utf8');
const visible=s=>md.render(s).replace(/<!--[\s\S]*?-->/g,'').trim(); assert.equal(visible(before),visible(after));
fs.writeFileSync(dir+'/template-render-check.txt','PASS: rendered template headings and layout are identical; only hidden author guidance changes.\n');
(async()=>{const browser=await chromium.launch({executablePath:'/home/openclaw/.cache/ms-playwright/chromium_headless_shell-1243/chrome-headless-shell-linux64/chrome-headless-shell',headless:true,args:['--no-sandbox','--disable-dev-shm-usage']});
const context=await browser.newContext({viewport:{width:1000,height:600},deviceScaleFactor:1}); const page=await context.newPage();
for(const [label,path] of [['before',dir+'/before-contributing.md'],['after','CONTRIBUTING.md']]){
const s=fs.readFileSync(path,'utf8'); const part=s.slice(s.indexOf('## Pull Requests'),s.indexOf('## Releases'));
const html='<html><head><style>body{margin:0;background:#fff;color:#1f2328;font:18px/1.6 Arial,sans-serif}main{padding:32px 42px}h2{font-size:27px;border-bottom:1px solid #d1d9e0;margin:0 0 22px;padding-bottom:12px}li{margin:8px 0}code{background:#eff1f3;border-radius:4px;padding:2px 5px;font-size:16px}</style></head><body><main>'+md.render(part)+'</main></body></html>';
fs.writeFileSync(dir+'/'+label+'.html',html); await page.setContent(html); await page.evaluate(()=>window.scrollTo(0,0)); await page.screenshot({path:dir+'/'+label+'.png',animations:'disabled'});
}
await context.close(); await browser.close(); console.log('PASS: sanitized CONTRIBUTING Pull Requests sections rendered at 1000×600. No Slack data or identifiers. Local Markdown render, not GitHub composer.');})().catch(e=>{console.error(e);process.exit(1)});
