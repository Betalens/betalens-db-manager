import {test,expect} from '@playwright/test';

test('Wind Excel 批量扫描、双库差异、确认提交、查询及回退',async({page,request})=>{
 page.on('dialog',d=>d.accept());
 const source=await (await request.get('http://127.0.0.1:18082/analyst-source')).json();
 await page.goto('/updates');
 await page.getByRole('button',{name:'Excel 导入',exact:true}).click();
 const excel=page.getByRole('region',{name:'Wind Excel 导入'});
 await excel.getByLabel('Excel 文件路径').fill(source.path);
 await excel.getByRole('button',{name:'预览新表结构',exact:true}).click();
 await expect(excel.getByRole('button',{name:'确认执行新表结构计划'})).toBeVisible();
 await excel.getByRole('button',{name:'确认执行新表结构计划'}).click();
 await expect(excel.getByRole('button',{name:'扫描并预览 Excel'})).toBeEnabled();
 await excel.getByRole('button',{name:'扫描并预览 Excel'}).click();
 await expect(excel.getByText('1 个文件，2 个工作表，6 条记录，1 个证券代码。')).toBeVisible();
 await excel.getByRole('checkbox',{name:/已审阅异常及快照限制/}).check();
 await excel.getByRole('button',{name:'创建 Excel 待提交任务'}).click();
 await expect(page).toHaveURL(/tasks\?task=/);
 const task=new URL(page.url()).searchParams.get('task');
 await expect.poll(async()=> (await (await request.get('/api/tasks/'+task)).json()).status,{timeout:60000}).toBe('ready_to_commit');
 for(const target of ['postgres','clickhouse']){
  const empty=await (await request.get('/api/query/analyst_forecast_record?target='+target)).json();
  expect(empty.rows).toHaveLength(0);
 }
 const detail=await (await request.get('/api/tasks/'+task)).json();
 expect(detail.preview.tables).toHaveLength(4);
 expect(detail.preview.tables.filter((t:any)=>t.table==='analyst_forecast_record').every((t:any)=>t.counts.inserted===6)).toBeTruthy();
 const panel=page.getByRole('region',{name:'任务执行详情'});
 await panel.getByRole('tab',{name:'缓存与写入审计'}).click();
 await expect(panel.getByRole('heading',{name:'缓存检查结果'})).toBeVisible();
 await panel.getByRole('button',{name:'提交标准化缓存',exact:true}).click();
 await expect.poll(async()=> (await (await request.get('/api/tasks/'+task)).json()).status,{timeout:60000}).toBe('completed');
 for(const target of ['postgres','clickhouse']){
  const rows=await (await request.get('/api/query/analyst_forecast_record?target='+target+'&forecast_year=2026&sheet_name=2026H1')).json();
  expect(rows.rows).toHaveLength(3);
  expect(rows.rows[0].peg_y).toBe('0.0000577936025902843');
  expect(rows.rows[0].available_at).toBeNull();
 }
 await page.goto('/updates?table=analyst_forecast_record');
 await page.getByText('查询机构预测明细与导出范围',{exact:true}).click();
 await page.getByLabel('工作表',{exact:true}).fill('2026H1');
 await page.getByRole('button',{name:'查询机构预测',exact:true}).click();
 await expect(page.getByText('0.0000577936025902843',{exact:true}).first()).toBeVisible();
 await page.getByLabel('查询表',{exact:true}).selectOption('analyst_forecast_export');
 await expect(page.getByLabel('机构原文',{exact:true})).toHaveCount(0);
 await page.getByRole('button',{name:'查询机构预测',exact:true}).click();
 await expect(page.getByText('analyst-source.xlsx',{exact:true}).first()).toBeVisible();
 await page.screenshot({path:'test-results/analyst-excel.png',fullPage:true});
 await page.goto('/tasks?task='+task);
 await panel.getByRole('button',{name:'回退本任务',exact:true}).click();
 await panel.getByRole('button',{name:'确认回退所选数据库'}).click();
 await expect.poll(async()=> (await (await request.get('/api/tasks/'+task)).json()).status,{timeout:60000}).toBe('rolled_back');
});
