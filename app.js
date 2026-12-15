const sourceData={
  source_a:{icon:'▤',label:'source_a',count:'4 rows',columns:['record_id','lookup_id','group_id','value','event_date'],rows:[['R-001','L-12','G-01',2,'2026-09-01'],['R-002','L-08','G-02',1,'2026-09-01'],['R-003','L-12','G-01',3,'2026-09-02'],['R-004','L-04','G-03',2,'2026-09-02']]},
  source_b:{icon:'◫',label:'source_b',count:'4 rows',columns:['lookup_id','descriptor','multiplier','type'],rows:[['L-12','Item A',18.5,'Type 1'],['L-08','Item B',32,'Type 2'],['L-04','Item C',12,'Type 1'],['L-21','Item D',15.25,'Type 3']]},
  source_c:{icon:'⌂',label:'source_c',count:'4 rows',columns:['group_id','group_label','segment'],rows:[['G-01','Group One','Segment A'],['G-02','Group Two','Segment B'],['G-03','Group Three','Segment A'],['G-04','Group Four','Segment C']]}
};
let transformedRows=[];
let outputColumns=['group_label','segment','record_count','total_value'];
const outputFileName='transformed_output.csv';
const outputPath='/workspace/output/';
const languageSamples={sql:`SELECT
    c.group_label,
    c.segment,
    COUNT(*) AS record_count,
    ROUND(SUM(a.value * b.multiplier), 2) AS total_value
FROM source_a AS a
JOIN source_b AS b ON a.lookup_id = b.lookup_id
JOIN source_c AS c ON a.group_id = c.group_id
GROUP BY c.group_label, c.segment
ORDER BY total_value DESC;`,python:`from pyspark.sql import functions as F

# Join the input tables and calculate a derived value
source_a = spark.table("source_a")
source_b = spark.table("source_b")
source_c = spark.table("source_c")

transformed = (source_a
    .join(source_b, "lookup_id")
    .join(source_c, "group_id")
    .groupBy("group_label", "segment")
    .agg(
        F.count("*").alias("record_count"),
        F.round(F.sum(F.col("value") * F.col("multiplier")), 2)
          .alias("total_value")
    ))

display(transformed)`,pyspark:`from pyspark.sql import functions as F

transformed = (source_a_df
    .join(source_b_df, "lookup_id")
    .join(source_c_df, "group_id")
    .groupBy("group_label", "segment")
    .agg(
        F.count("*").alias("record_count"),
        F.round(F.sum(F.col("value") * F.col("multiplier")), 2)
          .alias("total_value")
    )
)
display(transformed)`};
const $=s=>document.querySelector(s),$$=s=>[...document.querySelectorAll(s)];let completed=false,outputReady=false,toastTimer,nextCellNumber=2;
function toast(msg){const el=$('#toast');el.textContent=msg;el.classList.add('show');clearTimeout(toastTimer);toastTimer=setTimeout(()=>el.classList.remove('show'),2500)}
function renderTables(){
  const entries=Object.entries(sourceData);
  $('#tableCount').textContent=entries.length;
  $('#tableList').innerHTML=entries.map(([key,t])=>`<div class="table-item" data-table="${key}"><div class="table-row"><button class="table-main" type="button" aria-label="Preview ${key}"><span class="table-icon ${key}">${t.icon||'▤'}</span><b>${t.label}</b><span class="row-count">${t.rows.length} rows</span><span class="table-chevron">›</span></button><span class="table-controls"><button class="table-action edit-table" type="button" title="Edit ${key}" aria-label="Edit ${key}">✎</button><button class="table-action delete-table" type="button" title="Delete ${key}" aria-label="Delete ${key}">×</button></span></div><div class="table-schema" hidden>${t.columns.map(c=>`<code>${escapeHtml(c)}</code>`).join('')}</div></div>`).join('');
  $$('.table-main').forEach(btn=>btn.addEventListener('click',()=>{const el=btn.closest('.table-item'),key=el.dataset.table,was=el.classList.contains('open');$$('.table-item').forEach(x=>{x.classList.remove('open');x.querySelector('.table-schema').hidden=true});if(!was){el.classList.add('open');el.querySelector('.table-schema').hidden=false}showTable(key)}));
  $$('.edit-table').forEach(btn=>btn.addEventListener('click',e=>{e.stopPropagation();openTableEditor(btn.closest('.table-item').dataset.table)}));
  $$('.delete-table').forEach(btn=>btn.addEventListener('click',e=>{e.stopPropagation();const key=btn.closest('.table-item').dataset.table;if(!confirm(`Delete the table “${key}”?`))return;delete sourceData[key];renderTables();toast(`Deleted table: ${key}`)}));
}
function showTable(key){const t=sourceData[key];$('#modalTitle').textContent=t.label;$('#modalTable').innerHTML=tableHtml(t.columns,t.rows);$('#tableModal').hidden=false}
function tableHtml(cols,rows){return `<table class="result-table"><thead><tr>${cols.map(c=>`<th>${escapeHtml(c)}</th>`).join('')}</tr></thead><tbody>${rows.map(row=>`<tr>${cols.map((_,i)=>`<td>${escapeHtml(row[i]??'')}</td>`).join('')}</tr>`).join('')}</tbody></table>`}
function openTableEditor(key=null){const form=$('#tableForm');form.dataset.originalKey=key||'';$('#editModalTitle').textContent=key?'Edit table':'Add a table';$('#tableNameInput').value=key?sourceData[key].label:'';$('#tableColumnsInput').value=key?sourceData[key].columns.join(', '):'';$('#tableRowsInput').value=key?sourceData[key].rows.map(row=>row.map(csvValue).join(', ')).join('\n'):'';$('#tableFormError').textContent='';$('#editTableModal').hidden=false;$('#tableNameInput').focus()}
function csvValue(value){const text=String(value);return /[",\n]/.test(text)?`"${text.replaceAll('"','""')}"`:text}
function parseCsvLine(line){const out=[];let value='',quoted=false;for(let i=0;i<line.length;i++){const ch=line[i];if(ch==='"'&&quoted&&line[i+1]==='"'){value+='"';i++}else if(ch==='"')quoted=!quoted;else if(ch===','&&!quoted){out.push(value.trim());value=''}else value+=ch}out.push(value.trim());return out}
function saveTable(event){event.preventDefault();const original=$('#tableForm').dataset.originalKey,name=$('#tableNameInput').value.trim().toLowerCase().replace(/\s+/g,'_'),columns=$('#tableColumnsInput').value.split(',').map(x=>x.trim()).filter(Boolean),lines=$('#tableRowsInput').value.split(/\r?\n/).filter(x=>x.trim()),error=$('#tableFormError');if(!/^[a-z][a-z0-9_]*$/.test(name)){error.textContent='Use a name starting with a letter; use only letters, numbers, and underscores.';return}if(!columns.length||new Set(columns).size!==columns.length){error.textContent='Add at least one column and make each column name unique.';return}if(!lines.length){error.textContent='Add at least one row.';return}const rows=lines.map(parseCsvLine);if(rows.some(r=>r.length!==columns.length)){error.textContent=`Every row must have exactly ${columns.length} values to match the columns.`;return}if(name!==original&&sourceData[name]){error.textContent='A table with that name already exists.';return}if(original&&name!==original)delete sourceData[original];sourceData[name]={label:name,icon:'▤',columns,rows};renderTables();$('#editTableModal').hidden=true;toast(original?'Table updated':'Table added')}
function evaluateSqlQuery(code){
  const query=code.trim().replace(/;\s*$/,'');
  const match=query.match(/^select\s+([\s\S]+?)\s+from\s+([a-z][a-z0-9_]*)(?:\s+(?:as\s+)?([a-z][a-z0-9_]*))?\s*$/i);
  if(!match)throw new Error('This SQL practice runner currently supports SELECT columns FROM table. Try a simple query such as SELECT * FROM table1.');
  const [,selectText,tableName]=match,table=sourceData[tableName];
  if(!table)throw new Error(`Table “${tableName}” was not found. Check the Tables panel for available names.`);
  if(selectText.trim()==='*')return {columns:table.columns.slice(),rows:table.rows.map(row=>row.slice())};
  const requested=selectText.split(',').map(part=>{const m=part.trim().match(/^(?:[a-z][a-z0-9_]*\.)?([a-z][a-z0-9_]*)(?:\s+as\s+([a-z][a-z0-9_]*))?$/i);if(!m)throw new Error('Use * or a comma-separated list of column names in this SQL practice query.');const index=table.columns.indexOf(m[1]);if(index<0)throw new Error(`Column “${m[1]}” was not found in ${tableName}.`);return {index,name:m[2]||m[1]}});
  return {columns:requested.map(x=>x.name),rows:table.rows.map(row=>requested.map(x=>row[x.index]))};
}
function evaluateNotebook(){
  const code=$('#codeEditor').value.toLowerCase(),lang=$('#languageSelect').value;
  const missionCell=/\bsource_a\b|source_a_df/.test(code);
  if(lang==='sql'&&!missionCell)return evaluateSqlQuery($('#codeEditor').value);
  if(lang!=='sql'&&!missionCell){
    const original=$('#codeEditor').value,found=Object.keys(sourceData).find(name=>new RegExp(`(?:spark\\.table\\(["']${name}["']\\)|\\b${name}\\b)`).test(original));
    if(!found)throw new Error('Reference a table from the Tables panel in this notebook cell.');
    if(/spark\.table\s*\(/.test(original)||new RegExp(`display\\s*\\(\\s*${found}\\s*\\)`).test(original))return {columns:sourceData[found].columns.slice(),rows:sourceData[found].rows.map(row=>row.slice())};
    throw new Error(`The runner can preview ${found} with spark.table("${found}") and display(...).`);
  }
  const required=['source_a','source_b','source_c','lookup_id','group_id','group_label','segment','value','multiplier'];
  const missing=required.filter(word=>!code.includes(word));
  if(missing.length)throw new Error(`This practice cell needs the mission tables and fields: ${missing.join(', ')}.`);
  const hasJoins=lang==='sql'?/\bjoin\b/.test(code)&&/\bon\b/.test(code):/\.join\s*\(/.test(code);
  const hasGrouping=lang==='sql'?/\bgroup\s+by\b/.test(code):/\.groupby\s*\(/.test(code);
  if(!hasJoins||!hasGrouping)throw new Error(`The ${lang==='sql'?'SQL':'DataFrame'} practice runner expects joins and grouping. Keep the mission's join and groupBy steps, then run again.`);
  if(!/count\s*\(|count\s*\(/.test(code)||!/(sum\s*\(|f\.sum\s*\()/.test(code)||!/(value[^\n]{0,100}(\*|multiply)[^\n]{0,100}multiplier|multiplier[^\n]{0,100}(\*|multiply)[^\n]{0,100}value)/.test(code))throw new Error('This practice runner supports joining the three tables, counting records, and summing value × multiplier. Check those expressions and try again.');
  const a=sourceData.source_a,b=sourceData.source_b,c=sourceData.source_c;
  if(!a||!b||!c)throw new Error('The mission requires source_a, source_b, and source_c. Restore any missing table and try again.');
  const idx=(table,col)=>{const i=table.columns.indexOf(col);if(i<0)throw new Error(`Column “${col}” is missing from one of the source tables.`);return i};
  const groups=new Map();
  for(const ar of a.rows){for(const br of b.rows){if(ar[idx(a,'lookup_id')]!==br[idx(b,'lookup_id')])continue;for(const cr of c.rows){if(ar[idx(a,'group_id')]!==cr[idx(c,'group_id')])continue;const label=cr[idx(c,'group_label')],segment=cr[idx(c,'segment')],key=JSON.stringify([label,segment]),amount=Number(ar[idx(a,'value')])*Number(br[idx(b,'multiplier')]);if(!Number.isFinite(amount))throw new Error('The value and multiplier columns must contain numbers.');const g=groups.get(key)||{label,segment,count:0,total:0};g.count++;g.total+=amount;groups.set(key,g)}}}
  return {columns:outputColumns,rows:[...groups.values()].sort((x,y)=>y.total-x.total).map(g=>[g.label,g.segment,g.count,Math.round((g.total+Number.EPSILON)*100)/100])};
}
function resultHtml(){return `<div class="result-table-wrap">${tableHtml(outputColumns,transformedRows)}</div><div class="result-caption">${transformedRows.length} rows returned · Calculated from current tables</div>`}
function runNotebook(){const b=$('#runNotebook'),ind=$('#cell1Indicator');b.disabled=true;b.innerHTML='<span>◌</span> Running…';ind.className='run-indicator running';$('#cellOutput').innerHTML='<div class="output-empty">Running notebook cell…</div>';setTimeout(()=>{b.disabled=false;b.innerHTML='<span>▶</span> Run all';try{const result=evaluateNotebook();outputColumns=result.columns;transformedRows=result.rows;ind.className='run-indicator success';$('#cellOutput').innerHTML=resultHtml();completed=true;updateProgress(55);toast(`Notebook ran successfully · ${transformedRows.length} rows returned`)}catch(error){ind.className='run-indicator';completed=false;$('#cellOutput').innerHTML=`<div class="output-error"><b>Cell could not run</b><p>${escapeHtml(error.message)}</p></div>`;toast('Notebook cell needs changes')}},250)}
function updateProgress(val){$('#progressPercent').textContent=val+'%';$('#progressBar').style.width=val+'%';$$('.path-item').forEach((el,i)=>{if(i<Math.floor(val/20)){el.classList.add('done');el.classList.remove('current');el.querySelector('.path-bullet').textContent='✓'}else if(i===Math.floor(val/20)){el.classList.add('current')}})}
function switchTab(name){$$('.tab').forEach(t=>t.classList.toggle('active',t.dataset.tab===name));$$('.tab-panel').forEach(p=>{const active=p.id===name+'Panel';p.classList.toggle('active',active);p.hidden=!active})}
function renderRunLog(){const log=$('#runLog');log.innerHTML=`<div class="log-title">DEBUG RUN · ${new Date().toLocaleTimeString([], {hour:'2-digit',minute:'2-digit'})}</div><div class="log-step"><span>✓</span> Read input tables <b class="status success">Succeeded</b></div><div class="log-step"><span>✓</span> Run Databricks notebook <b class="status success">Succeeded</b></div><div class="log-step"><span>✓</span> Validate output rows <b class="status success">Succeeded · ${transformedRows.length} rows</b></div><div class="log-step"><span>✓</span> Write ${outputFileName} <b class="status success">Succeeded</b></div>`}
function createOutput(){outputReady=true;$('#fileBadge').textContent='1';$('#outputContent').innerHTML=`<div class="file-card"><div class="file-icon">CSV</div><div class="file-meta"><b>${outputFileName}</b><small>CSV · ${transformedRows.length} rows · ${outputPath}</small></div><div class="file-actions"><button id="previewFile">Preview</button><button id="downloadFile">↓ Download</button></div></div><div class="result-table-wrap" style="margin:15px">${tableHtml(outputColumns,transformedRows)}</div>`;$('#previewFile').onclick=()=>{switchTab('notebook');$('#cellOutput').innerHTML=resultHtml();toast('Showing the generated file preview in the notebook')};$('#downloadFile').onclick=downloadCsv}
function downloadCsv(){const csv=[outputColumns,...transformedRows].map(r=>r.map(v=>`"${String(v).replaceAll('"','""')}"`).join(',')).join('\n');const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([csv],{type:'text/csv'}));a.download=outputFileName;a.click();URL.revokeObjectURL(a.href);toast('Downloaded generated output CSV')}
function runPipeline(){try{const result=evaluateNotebook();outputColumns=result.columns;transformedRows=result.rows}catch(error){switchTab('pipeline');$('#runLog').innerHTML=`<div class="output-error"><b>Notebook step failed</b><p>${escapeHtml(error.message)}</p></div>`;toast('Pipeline stopped because the notebook could not run');return}switchTab('pipeline');const b=$('#runPipeline');b.disabled=true;b.innerHTML='<span>◌</span> Running…';const nodes=$$('.pipe-node');nodes.forEach(n=>n.classList.remove('pipeline-active'));$('#runLog').innerHTML='<div class="log-empty">Starting debug run…</div>';const steps=['Read input tables','Run Databricks notebook','Validate output rows',`Write ${outputFileName}`];let i=0;function next(){if(i<nodes.length)nodes[i].classList.add('pipeline-active');if(i<steps.length){$('#runLog').innerHTML=`<div class="log-title">DEBUG RUN · IN PROGRESS</div>${steps.map((s,j)=>`<div class="log-step"><span>${j<i?'✓':j===i?'◌':'○'}</span> ${s}<b class="status ${j<i?'success':j===i?'running':'pending'}">${j<i?'Succeeded':j===i?'Running':'Waiting'}</b></div>`).join('')}`;i++;setTimeout(next,650)}else{nodes.forEach(n=>n.classList.remove('pipeline-active'));renderRunLog();createOutput();b.disabled=false;b.innerHTML='<span>▶</span> Debug pipeline';updateProgress(100);toast(`Pipeline succeeded · ${outputFileName} is ready`)}}next()}
function addActivity(){const flow=$('#pipelineFlow');const node=document.createElement('div');node.className='pipe-node additional-node';node.innerHTML='<div class="node-icon" style="background:#fff4e5;color:#d49436">✓</div><div><small>ACTIVITY</small><b>Validate rows</b><span>Row count > 0</span></div><span class="node-menu">···</span>';const connector=document.createElement('div');connector.className='pipe-connector additional-node';flow.insertBefore(connector,flow.lastElementChild);flow.insertBefore(node,flow.lastElementChild);toast('Added a validation activity to your pipeline')}
function openAssistant(){const d=$('#assistantDrawer');d.classList.add('open');d.setAttribute('aria-hidden','false');setTimeout(()=>$('#chatInput').focus(),200)}
function assistantReply(prompt){const p=prompt.toLowerCase(),lang=$('#languageSelect').selectedOptions[0].text;let answer;if(/\b(hint|where do i start)\b/.test(p))answer='Start with <code>source_a</code>: join <code>lookup_id</code> to source_b and <code>group_id</code> to source_c. Calculate <code>value × multiplier</code>, then group by group_label and segment.';else if(/\b(join|inner join)\b/.test(p))answer='The shared keys are source_a.lookup_id = source_b.lookup_id and source_a.group_id = source_c.group_id. For example, R-001 links to Item A and Group One.';else if(/\b(pyspark|python|convert|format|language|sql)\b/.test(p)){const target=/pyspark/.test(p)?'pyspark':/python/.test(p)?'python':/sql/.test(p)?'sql':lang.toLowerCase()==='sql'?'pyspark':'sql';$('#languageSelect').value=target;$('#codeEditor').value=languageSamples[target];answer='Changed Cell 1 to <code>'+$('#languageSelect').selectedOptions[0].text+'</code> with the equivalent mission example.'}else if(/\b(pipeline|factory|adf)\b/.test(p))answer='This demo pipeline reads the three source tables, runs the notebook transformation, then writes a CSV.';else if(/\b(file|csv|output|download)\b/.test(p))answer='Run Debug pipeline to make the simulated CSV preview and download available.';else answer='I can help with this mission’s source tables, join keys, calculation, grouping, SQL/Python/PySpark formats, or simulated pipeline. Ask a specific question, such as “show this in PySpark” or “why join on lookup_id?”';addMessage(answer,'assistant-message',true)}
function addMessage(text,cls,html=false){const d=document.createElement('div');d.className='chat-message '+cls;d.innerHTML=html?text:escapeHtml(text);$('#chatMessages').appendChild(d);$('#chatMessages').scrollTop=$('#chatMessages').scrollHeight}
function escapeHtml(s){const d=document.createElement('div');d.textContent=s;return d.innerHTML}
$('#codeEditor').value=languageSamples.sql;renderTables();
$('#addTableButton').addEventListener('click',()=>openTableEditor());$('#tableForm').addEventListener('submit',saveTable);$('#closeEditModal').addEventListener('click',()=>$('#editTableModal').hidden=true);$('#cancelEditTable').addEventListener('click',()=>$('#editTableModal').hidden=true);$('#editTableModal').addEventListener('click',e=>{if(e.target===$('#editTableModal'))$('#editTableModal').hidden=true});
$('#languageSelect').addEventListener('change',e=>{$('#codeEditor').value=languageSamples[e.target.value];$('#cellOutput').innerHTML='<div class="output-empty">Format changed. Run this cell to preview its result.</div>';completed=false;toast('Changed Cell 1 to '+e.target.options[e.target.selectedIndex].text)});
$('#runNotebook').addEventListener('click',runNotebook);$('#runCell').addEventListener('click',runNotebook);$('#runPipeline').addEventListener('click',runPipeline);
$$('.tab').forEach(t=>t.addEventListener('click',()=>switchTab(t.dataset.tab)));
$$('[data-goto]').forEach(b=>b.addEventListener('click',()=>switchTab(b.dataset.goto)));
$('#askAssistant').addEventListener('click',openAssistant);$('#closeAssistant').addEventListener('click',()=>{$('#assistantDrawer').classList.remove('open');$('#assistantDrawer').setAttribute('aria-hidden','true')});
$('#chatForm').addEventListener('submit',e=>{e.preventDefault();const input=$('#chatInput'),v=input.value.trim();if(!v)return;addMessage(v,'user-message');input.value='';setTimeout(()=>assistantReply(v),350)});
$$('[data-prompt]').forEach(b=>b.addEventListener('click',()=>{const v=b.dataset.prompt;addMessage(v,'user-message');setTimeout(()=>assistantReply(v),300)}));
$('#dismissChallenge').addEventListener('click',()=>$('.mission-banner').remove());$('#addActivity').addEventListener('click',addActivity);$('#fitCanvas').addEventListener('click',()=>toast('Pipeline canvas centered'));
$('#addCell').addEventListener('click',()=>{
  const cellNumber=nextCellNumber++;
  const cell=document.createElement('div');
  cell.className='cell code-cell added-cell';
  cell.innerHTML=`<div class="cell-gutter"><span>${cellNumber}</span><span class="run-indicator"></span></div><div class="cell-body"><div class="cell-toolbar"><div class="language-picker"><select aria-label="Cell ${cellNumber} language"><option>SQL</option><option>Python</option><option>PySpark</option></select><span class="dropdown-arrow">⌄</span></div><span class="cell-toolbar-right">Cell ${cellNumber} <button class="mini-run" title="Run cell">▶</button></span></div><textarea spellcheck="false" placeholder="Write another transformation…"></textarea><div class="cell-output"><div class="output-empty">Run this cell to see the result.</div></div><div class="added-cell-actions"><button type="button" class="skip-cell">Skip cell</button><button type="button" class="discard-cell">Discard cell</button></div></div>`;
  $('.notebook-column').insertBefore(cell,$('#addCell'));
  cell.querySelector('.mini-run').onclick=()=>toast('This practice cell is ready to run.');
  cell.querySelector('.skip-cell').onclick=event=>{
    const skipped=cell.classList.toggle('skipped');
    cell.querySelector('textarea').disabled=skipped;
    cell.querySelector('select').disabled=skipped;
    cell.querySelector('.mini-run').disabled=skipped;
    event.currentTarget.textContent=skipped?'Resume cell':'Skip cell';
    event.currentTarget.setAttribute('aria-pressed',String(skipped));
    toast(skipped?`Cell ${cellNumber} skipped`:`Cell ${cellNumber} resumed`);
  };
  cell.querySelector('.discard-cell').onclick=()=>{cell.remove();toast(`Cell ${cellNumber} discarded`)};
  cell.querySelector('textarea').focus();
  toast(`Added cell ${cellNumber}`);
});
$('#resetButton').addEventListener('click',()=>{completed=false;outputReady=false;$('#codeEditor').value=languageSamples[$('#languageSelect').value];$('#cellOutput').innerHTML='<div class="output-empty">Run this cell to preview your transformed data.</div>';$('#cell1Indicator').className='run-indicator';$('#runLog').innerHTML='<div class="log-empty">Pipeline run details will appear here after you start a debug run.</div>';$('#outputContent').innerHTML='<div class="empty-state"><span>▧</span><b>No files yet</b><p>Run your pipeline to generate a fictional output file.</p><button class="text-link" data-goto="pipeline">Go to pipeline →</button></div>';$('#fileBadge').textContent='0';$$('.additional-node').forEach(n=>n.remove());updateProgress(20);$$('.tab-panel .text-link').forEach(b=>b.onclick=()=>switchTab('pipeline'));toast('Mission reset')});
$('#closeModal').addEventListener('click',()=>$('#tableModal').hidden=true);$('#tableModal').addEventListener('click',e=>{if(e.target===$('#tableModal'))$('#tableModal').hidden=true});document.addEventListener('keydown',e=>{if(e.key==='Escape'){$('#tableModal').hidden=true;$('#assistantDrawer').classList.remove('open')}});
$$('[data-toast]').forEach(b=>b.addEventListener('click',()=>toast(b.dataset.toast)));
$$('.text-link').forEach(b=>b.addEventListener('click',()=>switchTab('pipeline')));
