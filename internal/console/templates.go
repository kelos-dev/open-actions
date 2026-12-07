package console

const loginPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Sign in · Open Actions</title>
  <style>
    :root{color-scheme:dark;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0d1117;color:#f0f6fc}*{box-sizing:border-box}body{min-height:100vh;margin:0;display:grid;place-items:center;padding:24px;background:radial-gradient(circle at 50% 0,#161f2d 0,#0d1117 42%)}.shell{width:min(340px,100%);text-align:center}.mark{display:grid;place-items:center;width:52px;height:52px;margin:0 auto 24px;border:1px solid #30363d;border-radius:12px;background:#161b22;color:#58a6ff;font-size:24px;font-weight:800;box-shadow:0 8px 24px #01040980}h1{margin:0 0 20px;font-size:24px;font-weight:300;letter-spacing:-.01em}.card{padding:20px;text-align:left;border:1px solid #30363d;border-radius:6px;background:#161b22;box-shadow:0 8px 24px #01040966}.hint{margin:0 0 16px;color:#8b949e;font-size:14px;line-height:1.5}label{display:block;margin:0 0 8px;font-size:14px;font-weight:600}input,button{width:100%;border-radius:6px;font:inherit}input{height:34px;padding:5px 12px;border:1px solid #30363d;outline:none;background:#0d1117;color:#f0f6fc;box-shadow:inset 0 0 0 1px transparent}input:focus{border-color:#2f81f7;box-shadow:0 0 0 3px #2f81f74d}button{height:34px;margin-top:16px;border:1px solid #2ea043;background:#238636;color:#fff;font-size:14px;font-weight:600;cursor:pointer;box-shadow:0 1px 0 #1f6f32 inset}button:hover{background:#2ea043}button:disabled{opacity:.6;cursor:wait}#error{min-height:20px;margin:12px 0 0;color:#f85149;font-size:13px;text-align:center}.footer{margin:20px 0 0;color:#6e7681;font-size:12px}
  </style>
</head>
<body>
  <main class="shell">
    <div class="mark" aria-hidden="true">OA</div>
    <h1>Administrator sign in</h1>
    <form class="card" id="login">
      <p class="hint">Use the administrator token configured for this Console to run workflows and manage Project Secrets.</p>
      <label for="token">Administrator token</label>
      <input id="token" name="token" type="password" autocomplete="current-password" required autofocus>
      <button type="submit">Sign in</button>
      <p id="error" role="alert"></p>
    </form>
    <p class="footer">Workflow and Project administration</p>
  </main>
  <script>
    const form=document.getElementById('login');const error=document.getElementById('error');const button=form.querySelector('button');
    form.addEventListener('submit',async event=>{event.preventDefault();error.textContent='';button.disabled=true;
      try{const response=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token:form.token.value})});
        if(!response.ok){error.textContent='The token is invalid.';return}
        const next=new URLSearchParams(location.search).get('next');location.assign(next&&(next==='/dispatch'||next.startsWith('/dispatch?')||next==='/projects'||next.startsWith('/projects/')||next.startsWith('/runs/'))?next:'/projects');
      }catch(_){error.textContent='The Console is unavailable.'}finally{button.disabled=false}
    });
  </script>
</body>
</html>`

const globalNavStyle = `.topbar{height:64px;display:flex;align-items:center;gap:24px;padding:0 24px;border-bottom:1px solid #21262d;background:#010409}@media(max-width:480px){.topbar{gap:12px;padding:0 12px}.topbar .brand span:last-child{display:none}}`

const globalNav = `<nav class="topbar" aria-label="Global"><a class="brand" aria-label="Open Actions" href="/"><span class="brand-mark" aria-hidden="true">OA</span><span>Open Actions</span></a><a href="/projects">Projects</a><a href="/runners">Runners</a><a href="/dispatch">Run workflow</a></nav>`

const mainPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Workflow runs · Open Actions</title>
  <style>
    :root{color-scheme:dark;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0d1117;color:#f0f6fc}*{box-sizing:border-box}body{margin:0;background:#0d1117;color:#f0f6fc;font-size:14px}a{color:#58a6ff;text-decoration:none}a:hover{text-decoration:underline}` + globalNavStyle + `.brand{display:flex;align-items:center;gap:10px;color:#f0f6fc;font-weight:600}.brand:hover{text-decoration:none}.brand-mark{display:grid;place-items:center;width:30px;height:30px;border:1px solid #30363d;border-radius:7px;color:#58a6ff;font-size:12px;font-weight:800}.page{width:min(1180px,100%);margin:0 auto;padding:32px 32px 56px}.page-heading{display:flex;align-items:flex-end;justify-content:space-between;gap:24px;margin-bottom:20px}.page-heading h1{margin:0 0 6px;font-size:24px;font-weight:600;letter-spacing:-.01em}.page-heading p{margin:0;color:#8b949e}.count{min-width:20px;padding:2px 8px;border-radius:20px;background:#30363d;color:#c9d1d9;font-size:12px;text-align:center}.runs{overflow:hidden;border:1px solid #30363d;border-radius:6px}.run{display:grid;grid-template-columns:minmax(280px,1fr) minmax(150px,.55fr) 130px 170px;align-items:center;gap:20px;min-height:76px;padding:14px 16px;border-bottom:1px solid #21262d}.run:last-child{border-bottom:0}.run:hover{background:#161b2266}.run-link{display:flex;align-items:center;gap:12px;min-width:0;color:#f0f6fc}.run-link:hover{color:#58a6ff;text-decoration:none}.status-mark{display:grid;place-items:center;flex:0 0 auto;width:20px;height:20px;border:2px solid currentColor;border-radius:50%;font-size:11px;font-weight:800}.status-mark.succeeded{color:#3fb950}.status-mark.failed{color:#f85149}.status-mark.running,.status-mark.cancelling{color:#d29922;border-style:dashed}.status-mark.queued{color:#8b949e}.status-mark.succeeded::after{content:"✓"}.status-mark.failed::after{content:"×"}.status-mark.queued::after{content:"·"}.run-name{min-width:0}.run-name strong,.run-name small{display:block;overflow-wrap:anywhere}.run-name small{margin-top:4px;color:#8b949e;font-weight:400}.revision{min-width:0;color:#c9d1d9}.revision span{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.revision code{display:inline-block;margin-top:4px;color:#8b949e;font:12px ui-monospace,SFMono-Regular,Consolas,monospace}.detail{color:#8b949e;font-size:13px}.status{color:#c9d1d9}.status small{display:block;margin-top:4px;color:#8b949e}.time{display:block;margin-top:4px}.empty{padding:52px 24px;text-align:center}.empty strong{display:block;margin-bottom:6px;font-size:16px}.empty span{color:#8b949e}@media(max-width:800px){.topbar{padding:0 16px}.page{padding:24px 16px 40px}.page-heading{align-items:flex-start}.run{grid-template-columns:minmax(0,1fr) auto}.run .revision,.run .event{display:none}.run .status{text-align:right}}
    .filters{display:grid;grid-template-columns:minmax(140px,.7fr) minmax(180px,.8fr) minmax(240px,1.5fr);align-items:end;gap:12px;margin-bottom:20px}.filters .filter{min-width:0}.filters label{display:block;min-width:0;color:#8b949e;font-size:12px;font-weight:600}.filters select,.filters input{display:block;width:100%;min-width:0;height:34px;margin-top:6px;padding:0 8px;border:1px solid #30363d;border-radius:6px;background:#161b22;color:#f0f6fc;font:13px -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}.filters button{height:34px;padding:0 12px;border:1px solid #30363d;border-radius:6px;background:#21262d;color:#f0f6fc;font:inherit;cursor:pointer}.filter-actions{grid-column:1/-1;display:flex;justify-content:flex-end;gap:16px}.filters a{line-height:34px;white-space:nowrap}.filter-status{color:#8b949e}.filter-status:empty{margin:0}.run-number{margin-left:6px;color:#8b949e;font-size:12px;font-weight:400}.run-name .workflow-path{white-space:normal;overflow-wrap:anywhere;font-size:12px}.filters select:focus-visible,.filters input:focus-visible,.filters button:focus-visible{outline:2px solid #58a6ff;outline-offset:2px}@media(max-width:800px){.filters{grid-template-columns:1fr 1fr}.filters .workflow-filter,.filters .event-filter{grid-column:1/-1}}@media(max-width:480px){.filters{grid-template-columns:1fr}.filters .workflow-filter,.filters .event-filter{grid-column:auto}.run{grid-template-columns:minmax(0,1fr);gap:10px}.run .status{display:flex;flex-wrap:wrap;align-items:center;gap:8px 12px;padding-left:32px;text-align:left}.run .status small,.run .status .time{margin-top:0}}
  </style>
</head>
<body>
  ` + globalNav + `
  <main class="page">
    <header class="page-heading"><div><h1>Workflow runs</h1><p>{{if .Filtered}}Filtered workflow activity{{else}}Workflow activity across all namespaces{{end}}{{if .Truncated}} · Showing {{.Limit}} most recent runs{{end}}</p></div><span class="count" aria-label="Workflow run count">{{len .Runs}}</span></header>
    <form class="filters" id="run-filters" method="get" action="/" aria-label="Filter workflow runs">
      <div class="filter"><label for="run-project">Project</label><select id="run-project" name="project"><option value="">All projects</option>{{range .Projects}}<option value="{{.Value}}"{{if eq .Value $.Filter.Project}} selected{{end}}>{{.Label}}</option>{{end}}</select></div>
      <div class="filter"><label for="run-repository">Repository</label><select id="run-repository" name="repository"><option value="">All repositories</option>{{range .Repositories}}<option value="{{.Value}}"{{if eq .Value $.RepositoryFilter}} selected{{end}}>{{.Label}}</option>{{end}}</select></div>
      <div class="filter workflow-filter"><label for="run-workflow">Workflow</label><select id="run-workflow" name="workflow"><option value="">All workflows</option>{{range .Workflows}}<option value="{{.Value}}"{{if eq .Value $.Filter.WorkflowPath}} selected{{end}}>{{.Label}}</option>{{end}}</select></div>
      <div class="filter"><label for="run-status">Status</label><select id="run-status" name="status"><option value="">All statuses</option>{{range .Statuses}}<option value="{{.Value}}"{{if eq .Value $.Filter.Status}} selected{{end}}>{{.Label}}</option>{{end}}</select></div>
      <div class="filter"><label for="run-ref">Branch/ref</label><input id="run-ref" name="ref" type="search" list="run-refs" value="{{.Filter.Ref}}" placeholder="All branches and tags" autocomplete="off"><datalist id="run-refs">{{range .Refs}}<option value="{{.Value}}">{{.Label}}</option>{{end}}</datalist></div>
      <div class="filter event-filter"><label for="run-event">Event</label><select id="run-event" name="event"><option value="">All events</option>{{range .Events}}<option value="{{.Value}}"{{if eq .Value $.Filter.Event}} selected{{end}}>{{.Label}}</option>{{end}}</select></div>
      <div class="filter-actions"><button type="submit">Apply</button><a id="clear-filters" href="/"{{if not .Filtered}} hidden{{end}}>Clear filters</a></div>
    </form>
    <p class="filter-status" id="filter-status" role="status"></p>
    <section class="runs" aria-label="Workflow runs" data-duration-url="{{.DurationsURL}}">
      <script id="run-durations" type="application/json">{{.Durations}}</script>
      {{range .Runs}}<article class="run">
        <a class="run-link" href="{{.URL}}"><span class="status-mark {{.StatusClass}}" data-status-class="{{.URL}}" aria-hidden="true"></span><span class="run-name"><strong>{{.WorkflowName}} <span class="run-number">{{.RunLabel}}</span></strong><small>{{.Repository}} · {{.Namespace}}/{{.Project}}</small><small class="workflow-path">{{.WorkflowPath}}</small></span></a>
        <div class="revision"><span>{{if .RefName}}{{.RefName}}{{else}}—{{end}}</span><code title="{{.Revision}}">{{.ShortRevision}}</code></div>
        <div class="detail event">{{.Event}}</div>
        <div class="detail status"><span data-status="{{.URL}}">{{.Status}}</span><small data-duration="{{.URL}}" title="Workflow run duration">{{.Duration}}</small>{{if .Created}}<time class="time" data-time="{{.Created}}">{{.Created}}</time>{{end}}</div>
      </article>{{else}}<div class="empty">{{if .Filtered}}<strong>No matching workflow runs</strong><span>Change or clear the filters to see other retained runs.</span>{{else}}<strong>No workflow runs</strong><span>Runs will appear here when a configured project receives a supported event.</span>{{end}}</div>{{end}}
    </section>
  </main>
  <script>
    const filters = document.getElementById('run-filters');
    const filterStatus = document.getElementById('filter-status');
    const filterButton = filters.querySelector('button');
    const clearFilters = document.getElementById('clear-filters');
    const scopeNames = ['project', 'repository', 'workflow'];
    const filterNames = [...scopeNames, 'status', 'ref', 'event'];
    let filterRequest;
    let requestedFilterURL;
    filterButton.hidden = true;
    function formatRunTimes() {
      for (const element of document.querySelectorAll('[data-time]')) {
        const date = new Date(element.dataset.time);
        if (!Number.isNaN(date.valueOf())) element.textContent = new Intl.DateTimeFormat(undefined, {dateStyle: 'medium', timeStyle: 'short'}).format(date);
      }
    }
    function selectedFiltersURL() {
      const query = new URLSearchParams();
      for (const name of filterNames) if (filters.elements[name].value) query.set(name, filters.elements[name].value);
      const search = query.toString();
      return '/' + (search ? '?' + search : '');
    }
    async function refreshRunFilters(url, pushHistory = true) {
      requestedFilterURL = url;
      if (filterRequest) filterRequest.abort();
      const request = new AbortController();
      filterRequest = request;
      const refAtRequest = filters.elements.ref.value;
      document.querySelector('.runs').setAttribute('aria-busy', 'true');
      filterStatus.textContent = 'Updating workflow runs…';
      filterButton.hidden = true;
      try {
        const response = await fetch(url, {signal: request.signal, cache: 'no-store'});
        if (!response.ok) throw new Error('Unable to load workflow runs');
        const page = new DOMParser().parseFromString(await response.text(), 'text/html');
        if (request.signal.aborted) return;
        for (const name of filterNames) {
          const select = filters.elements[name];
          const next = page.getElementById('run-' + name);
          const value = next.value;
          const options = name === 'ref' ? document.getElementById('run-refs') : select;
          const nextOptions = name === 'ref' ? page.getElementById('run-refs') : next;
          const sameOptions = options.options.length === nextOptions.options.length && Array.from(options.options).every((option, index) => option.value === nextOptions.options[index].value && option.text === nextOptions.options[index].text);
          if (!sameOptions) options.replaceChildren(...nextOptions.options);
          if (name !== 'ref' || select.value === refAtRequest) select.value = value;
        }
        stopDurationTracking();
        const runs = page.querySelector('.runs');
        document.querySelector('.runs').replaceWith(runs);
        document.querySelector('.page-heading').replaceWith(page.querySelector('.page-heading'));
        const hideClearFilters = page.getElementById('clear-filters').hidden;
        if (hideClearFilters && document.activeElement === clearFilters) filters.elements.project.focus();
        clearFilters.hidden = hideClearFilters;
        formatRunTimes();
        stopDurationTracking = trackDurations(JSON.parse(runs.querySelector('#run-durations').textContent), runs.dataset.durationUrl);
        if (pushHistory && url !== location.pathname + location.search) history.pushState(null, '', url);
        const count = runs.querySelectorAll('.run').length;
        filterStatus.textContent = count + (count === 1 ? ' workflow run shown' : ' workflow runs shown');
      } catch (_) {
        if (request.signal.aborted) return;
        filterStatus.textContent = 'Could not update workflow runs. Try again.';
        filterButton.textContent = 'Retry';
        filterButton.hidden = false;
      } finally {
        if (!request.signal.aborted) {
          document.querySelector('.runs').removeAttribute('aria-busy');
          for (const name of filterNames) filters.elements[name].disabled = false;
        }
      }
    }
    filters.addEventListener('change', event => {
      const index = scopeNames.indexOf(event.target.name);
      for (const name of index < 0 ? [] : scopeNames.slice(index + 1)) {
        filters.elements[name].value = '';
        filters.elements[name].disabled = true;
      }
      refreshRunFilters(selectedFiltersURL());
    });
    filters.addEventListener('submit', event => { event.preventDefault(); refreshRunFilters(requestedFilterURL || selectedFiltersURL()); });
    clearFilters.addEventListener('click', event => {
      if (event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      refreshRunFilters('/');
    });
    window.addEventListener('popstate', () => refreshRunFilters(location.pathname + location.search, false));
    formatRunTimes();
  </script>
` + durationScript + `
</body>
</html>`

const listPageStyle = `:root{color-scheme:dark;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0d1117;color:#f0f6fc}*{box-sizing:border-box}body{margin:0;background:#0d1117;color:#f0f6fc;font-size:14px}a{color:#58a6ff;text-decoration:none}a:hover{text-decoration:underline}` + globalNavStyle + `.brand{display:flex;align-items:center;gap:10px;color:#f0f6fc;font-weight:600}.brand:hover{text-decoration:none}.brand-mark{display:grid;place-items:center;width:30px;height:30px;border:1px solid #30363d;border-radius:7px;color:#58a6ff;font-size:12px;font-weight:800}.page{width:min(1000px,100%);margin:0 auto;padding:32px 32px 56px}.page-heading{display:flex;align-items:flex-end;justify-content:space-between;gap:24px;margin-bottom:20px}.page-heading h1{margin:0 0 6px;font-size:24px}.page-heading p{margin:0;color:#8b949e}.count{padding:2px 8px;border-radius:20px;background:#30363d;color:#c9d1d9;font-size:12px}`

const projectsPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Projects · Open Actions</title>
  <style>
    ` + listPageStyle + `.projects{overflow:hidden;border:1px solid #30363d;border-radius:6px}.project{display:grid;grid-template-columns:minmax(240px,1fr) 170px 160px;align-items:center;gap:20px;min-height:72px;padding:14px 16px;border-bottom:1px solid #21262d}.project:last-child{border-bottom:0}.project:hover{background:#161b2266}.project-name{color:#f0f6fc}.project-name strong,.project-name small{display:block}.project-name small,.detail{margin-top:4px;color:#8b949e}.status{display:flex;align-items:center;gap:8px}.status-mark{width:12px;height:12px;border:2px solid currentColor;border-radius:50%}.status-mark.succeeded{color:#3fb950}.status-mark.failed{color:#f85149}.status-mark.queued{color:#8b949e}.empty{padding:48px;text-align:center;color:#8b949e}@media(max-width:800px){.topbar{padding:0 16px}}@media(max-width:680px){.page{padding:24px 16px}.project{grid-template-columns:1fr auto}.project .secret{display:none}}
  </style>
</head>
<body>
  ` + globalNav + `
  <main class="page">
    <header class="page-heading"><div><h1>Projects</h1><p>Workflow sources and Project-scoped configuration</p></div><span class="count">{{len .Projects}}</span></header>
    <section class="projects" aria-label="Projects">
      {{range .Projects}}<article class="project">
        <a class="project-name" href="{{.URL}}"><strong>{{.Name}}</strong><small>{{.Namespace}}</small></a>
        <div class="status"><span class="status-mark {{.StatusClass}}" aria-hidden="true"></span><span>{{.Status}}</span></div>
        <div class="detail secret">{{if .SecretName}}{{.SecretName}}{{else}}No Secret{{end}}</div>
      </article>{{else}}<div class="empty">No Projects are configured.</div>{{end}}
    </section>
  </main>
</body>
</html>`

const runnersPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Runners · Open Actions</title>
  <style>
    ` + listPageStyle + `
    .runner-filters:not([hidden]){display:flex;flex-wrap:wrap;align-items:end;gap:12px;margin-bottom:20px}
    .runner-filters .field{flex:1;min-width:130px}.runner-filters label{color:#c9d1d9;font-weight:600}.runner-filters .field:first-child{flex:2;min-width:min(240px,100%)}
    .runner-filters .project-filter{min-width:min(220px,100%)}
    .runner-filters input,.runner-filters select,.runner-filters button{height:34px;padding:5px 10px;border:1px solid #30363d;border-radius:6px;color:#f0f6fc;background:#0d1117;font:inherit}
    .runner-filters input,.runner-filters select{display:block;width:100%;margin-top:6px;font-weight:400}.runner-filters button{cursor:pointer}
    .runners{overflow:auto;border:1px solid #30363d;border-radius:6px}
    table{width:100%;border-collapse:collapse;text-align:left}
    th,td{padding:14px 16px;border-bottom:1px solid #21262d;vertical-align:top;overflow-wrap:anywhere}
    thead{background:#161b22;color:#c9d1d9}tbody th{font-weight:600}tbody tr:last-child>*{border-bottom:0}
    small{display:block;margin-top:4px;color:#8b949e;font-weight:400}
    .health,.capacity{white-space:nowrap}.health[data-status="Ready"]{color:#3fb950}.health[data-status="Not ready"]{color:#f85149}.capacity[data-status="Busy"]{color:#d29922}
    .empty{margin:0;padding:48px;text-align:center;color:#8b949e}
    @media(max-width:680px){.page{padding:24px 16px}table{min-width:540px}}
  </style>
</head>
<body>
  ` + globalNav + `
  <main class="page">
    <header class="page-heading"><div><h1>Runners</h1><p>Runners across all namespaces</p></div><output class="count" id="runner-count" aria-label="Matching runners">{{len .}}</output></header>
    <form class="runner-filters" id="runner-filters" aria-label="Filter runners" hidden>
      <div class="field"><label for="runner-search">Search runners</label><input id="runner-search" type="search" name="search" placeholder="Name, namespace, or project"></div>
      <div class="field project-filter"><label for="runner-project">Project</label><select id="runner-project" name="project"><option value="">All projects</option></select></div>
      <div class="field"><label for="runner-health">Health</label><select id="runner-health" name="health"><option value="">All health states</option><option>Ready</option><option>Not ready</option><option>Unknown</option></select></div>
      <div class="field"><label for="runner-capacity">Capacity</label><select id="runner-capacity" name="capacity"><option value="">All capacities</option><option>Idle</option><option>Busy</option><option>Unknown</option></select></div>
      <button type="button" id="clear-runner-filters" hidden>Clear filters</button>
    </form>
    <div class="runners" id="runner-list">
      {{if .}}<table aria-label="Runners">
        <thead><tr><th>Runner</th><th>Project</th><th>Health</th><th>Capacity</th><th>Assigned job</th></tr></thead>
        <tbody>{{range .}}<tr data-search="{{.Namespace}}/{{.Name}} {{.Namespace}}/{{.Project}}" data-project="{{.Namespace}}/{{.Project}}">
          <th scope="row">{{.Name}}<small>{{.Namespace}}</small></th>
          <td><a href="/projects/{{.Namespace}}/{{.Project}}">{{.Project}}</a></td>
          <td class="health" data-status="{{.Health}}">{{.Health}}</td>
          <td class="capacity" data-status="{{.Capacity}}">{{.Capacity}}</td>
          <td>{{if .Job}}{{.Job}}{{else}}—{{end}}</td>
        </tr>{{end}}</tbody>
      </table><p class="empty" hidden>No runners match these filters.</p>{{else}}<p class="empty">No runners are configured.</p>{{end}}
    </div>
  </main>
  <script>
    ` + refreshInteractionScript + `
    const filters = document.getElementById('runner-filters');
    const count = document.getElementById('runner-count');
    const clear = document.getElementById('clear-runner-filters');
    const project = filters.elements.project;
    function updateProjects(list) {
      const selected = project.value;
      const projects = new Set(Array.from(list.querySelectorAll('tr[data-project]'), row => row.dataset.project));
      if (selected) projects.add(selected);
      const values = ['', ...Array.from(projects).sort()];
      if (values.length === project.options.length && values.every((value, i) => value === project.options[i].value)) return;
      project.replaceChildren(...values.map(value => new Option(value || 'All projects', value)));
      project.value = selected;
    }
    function filterList(list) {
      const table = list.querySelector('table');
      if (!table) return 0;
      const search = filters.elements.search.value.trim().toLowerCase();
      const health = filters.elements.health.value;
      const capacity = filters.elements.capacity.value;
      let matches = 0;
      for (const row of table.tBodies[0].rows) {
        row.hidden = !row.dataset.search.includes(search)
          || (project.value !== '' && row.dataset.project !== project.value)
          || (health !== '' && row.querySelector('.health').dataset.status !== health)
          || (capacity !== '' && row.querySelector('.capacity').dataset.status !== capacity);
        if (!row.hidden) matches++;
      }
      table.hidden = matches === 0;
      list.querySelector('.empty').hidden = matches > 0;
      return matches;
    }
    function applyFilters() {
      count.textContent = filterList(document.getElementById('runner-list'));
      clear.hidden = !filters.elements.search.value && !project.value && !filters.elements.health.value && !filters.elements.capacity.value;
    }
    filters.addEventListener('input', applyFilters);
    project.addEventListener('change', () => updateProjects(document.getElementById('runner-list')));
    filters.addEventListener('submit', event => event.preventDefault());
    clear.addEventListener('click', () => {
      filters.reset();
      updateProjects(document.getElementById('runner-list'));
      filters.elements.search.focus();
      applyFilters();
    });
    updateProjects(document.getElementById('runner-list'));
    filters.hidden = false;
    applyFilters();
    async function refreshRunners() {
      try {
        if (document.hidden) return;
        const response = await fetch('/runners', {cache: 'no-store'});
        if (!response.ok) return;
        const page = new DOMParser().parseFromString(await response.text(), 'text/html');
        const current = document.getElementById('runner-list');
        const next = page.getElementById('runner-list');
        if (!next || refreshInteractionActive([current])) return;
        updateProjects(next);
        const matches = filterList(next);
        if (!current.isEqualNode(next)) current.replaceWith(next);
        if (count.textContent !== String(matches)) count.textContent = matches;
      } catch (_) {
        // Keep the last successful list while the Console is unreachable.
      } finally {
        setTimeout(refreshRunners, 5000);
      }
    }
    setTimeout(refreshRunners, 5000);
  </script>
</body>
</html>`

const projectPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{{.Name}} · Projects · Open Actions</title>
  <style>
    :root{color-scheme:dark;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0d1117;color:#f0f6fc}*{box-sizing:border-box}body{margin:0;background:#0d1117;color:#f0f6fc;font-size:14px}a{color:#58a6ff;text-decoration:none}a:hover{text-decoration:underline}` + globalNavStyle + `.brand{display:flex;align-items:center;gap:10px;color:#f0f6fc;font-weight:600}.brand:hover{text-decoration:none}.brand-mark{display:grid;place-items:center;width:30px;height:30px;border:1px solid #30363d;border-radius:7px;color:#58a6ff;font-size:12px;font-weight:800}.page{width:min(900px,100%);margin:0 auto;padding:28px 32px 56px}.breadcrumbs{display:flex;gap:8px;margin-bottom:22px;color:#8b949e}.heading{display:flex;align-items:flex-start;justify-content:space-between;gap:20px;margin-bottom:24px}.heading h1{margin:0 0 6px;font-size:24px}.muted{color:#8b949e}.pill{display:flex;align-items:center;gap:7px}.status-mark{width:12px;height:12px;border:2px solid currentColor;border-radius:50%}.status-mark.succeeded{color:#3fb950}.status-mark.failed{color:#f85149}.status-mark.queued{color:#8b949e}.summary,.panel{padding:20px;border:1px solid #30363d;border-radius:6px}.summary{display:grid;grid-template-columns:170px 1fr;gap:12px 20px;margin-bottom:28px}.summary dt{color:#8b949e}.summary dd{margin:0;overflow-wrap:anywhere}.panel+.panel{margin-top:28px}.panel h2{margin:0 0 6px;font-size:18px}.hint{margin:0 0 18px;color:#8b949e;line-height:1.5}.notice{padding:12px;border:1px solid #30363d;border-radius:6px;background:#161b22;color:#c9d1d9}.secret-list{margin:0 0 22px;padding:0;list-style:none;border:1px solid #30363d;border-radius:6px}.secret-row{display:flex;align-items:center;justify-content:space-between;gap:16px;min-height:48px;padding:8px 12px;border-bottom:1px solid #21262d}.secret-row:last-child{border-bottom:0}.secret-row code{font:13px ui-monospace,SFMono-Regular,Consolas,monospace}.secret-row form{margin:0}.form{display:grid;grid-template-columns:minmax(180px,.7fr) minmax(220px,1fr) auto;align-items:end;gap:12px}.field label{display:block;margin-bottom:7px;font-size:13px;font-weight:600}.field input,.field textarea{width:100%;height:34px;padding:5px 10px;border:1px solid #30363d;border-radius:6px;background:#0d1117;color:#f0f6fc;font:inherit}.field input:focus,.field textarea:focus{border-color:#2f81f7;outline:none;box-shadow:0 0 0 3px #2f81f74d}.field textarea{height:auto;min-height:70px;resize:vertical}.variable-list{display:grid;gap:16px;margin:0 0 22px}.variable-row{border-bottom:1px solid #21262d;padding-bottom:16px}.variable-row code{overflow-wrap:anywhere}.variable-row pre{white-space:pre-wrap;overflow-wrap:anywhere}.variable-row .field{margin:10px 0}.variable-actions{display:flex;gap:8px}button{height:34px;padding:0 14px;border:1px solid #2ea043;border-radius:6px;background:#238636;color:#fff;font-weight:600;cursor:pointer}.delete{border-color:#da3633;background:#b62324}.empty{padding:18px;color:#8b949e;text-align:center}@media(max-width:800px){.topbar{padding:0 16px}}@media(max-width:680px){.page{padding:22px 16px}.heading{display:block}.pill{margin-top:12px}.summary{grid-template-columns:1fr}.summary dd{margin-bottom:8px}.form{grid-template-columns:1fr}}
  </style>
</head>
<body>
  ` + globalNav + `
  <main class="page">
    <div class="breadcrumbs"><a href="/projects">Projects</a><span>/</span><span>{{.Namespace}}</span><span>/</span><span>{{.Name}}</span></div>
    <header class="heading"><div><h1>{{.Name}}</h1><span class="muted">{{.Namespace}}</span></div><div class="pill"><span class="status-mark {{.StatusClass}}" aria-hidden="true"></span><span>{{.Status}}</span></div></header>
    <dl class="summary">
      <dt>Installation</dt><dd>{{.Installation}}</dd>
      <dt>Workflow directory</dt><dd><code>{{.WorkflowDirectory}}</code></dd>
      <dt>Secret</dt><dd>{{if .SecretName}}<code>{{.SecretName}}</code>{{else}}Not configured{{end}}</dd>
      <dt>Variables ConfigMap</dt><dd>{{if .ConfigMapName}}<code>{{.ConfigMapName}}</code>{{else}}Not configured{{end}}</dd>
      <dt>Configuration</dt><dd>{{.StatusMessage}}</dd>
    </dl>
    <section class="panel" aria-label="Workflow secrets">
      <h2>Workflow secrets</h2>
      <p class="hint">Secret values are write-only. Existing values are never returned to the browser.</p>
      {{if .SecretName}}
        {{if .SecretMissing}}<p class="notice">The referenced Secret does not exist. Adding the first value will create it.</p>{{end}}
        <ul class="secret-list">
          {{range .SecretNames}}<li class="secret-row"><code>{{.}}</code>{{if $.CanManageValues}}<form method="post" action="{{$.SecretsURL}}" onsubmit="return confirm('Delete this workflow secret?')"><input type="hidden" name="csrf" value="{{$.CSRFToken}}"><input type="hidden" name="action" value="delete"><input type="hidden" name="name" value="{{.}}"><button class="delete" type="submit">Delete</button></form>{{end}}</li>{{else}}<li class="empty">No workflow secrets are configured.</li>{{end}}
        </ul>
        {{if .CanManageValues}}
          <form class="form" method="post" action="{{.SecretsURL}}">
            <input type="hidden" name="csrf" value="{{.CSRFToken}}"><input type="hidden" name="action" value="set">
            <div class="field"><label for="secret-name">Name</label><input id="secret-name" name="name" pattern="[A-Za-z_][A-Za-z0-9_]*" maxlength="255" autocomplete="off" required></div>
            <div class="field"><label for="secret-value">New value</label><input id="secret-value" name="value" type="password" autocomplete="new-password" required></div>
            <button type="submit">Add or replace</button>
          </form>
        {{else}}<p class="notice"><a href="{{.LoginURL}}">Sign in as an administrator</a> to add, replace, or delete workflow secrets.</p>{{end}}
      {{else}}<p class="notice">Configure <code>spec.secrets.secretRef</code> before managing workflow secrets.</p>{{end}}
    </section>
    <section class="panel" aria-label="Workflow variables">
      <h2>Workflow variables</h2>
      <p class="hint">Variables are available through the vars context. Their values are visible to anyone with Console access.</p>
      {{if .ConfigMapName}}
        {{if .VariablesMissing}}<p class="notice">The referenced ConfigMap does not exist. Adding the first variable will create it.</p>{{end}}
        <div class="variable-list">
          {{range $index, $variable := .Variables}}<div class="variable-row">
            {{if $.CanManageValues}}<form method="post" action="{{$.VariablesURL}}">
              <input type="hidden" name="csrf" value="{{$.CSRFToken}}"><input type="hidden" name="name" value="{{$variable.Name}}">
              <div class="field"><label for="variable-{{$index}}"><code>{{$variable.Name}}</code></label><textarea id="variable-{{$index}}" name="value" rows="2" spellcheck="false">
{{$variable.Value}}</textarea></div>
              <div class="variable-actions"><button type="submit" name="action" value="set">Save</button><button class="delete" type="submit" name="action" value="delete" formnovalidate onclick="return confirm('Delete this workflow variable?')">Delete</button></div>
            </form>{{else}}<code>{{$variable.Name}}</code><pre>{{$variable.Value}}</pre>{{end}}
          </div>{{else}}<p class="empty">No workflow variables are configured.</p>{{end}}
        </div>
        {{if .CanManageValues}}
          <form class="form" method="post" action="{{.VariablesURL}}">
            <input type="hidden" name="csrf" value="{{.CSRFToken}}"><input type="hidden" name="action" value="set">
            <div class="field"><label for="variable-name">Name</label><input id="variable-name" name="name" pattern="[A-Za-z_][A-Za-z0-9_]*" maxlength="255" autocomplete="off" required></div>
            <div class="field"><label for="variable-value">Value</label><textarea id="variable-value" name="value" rows="2" spellcheck="false"></textarea></div>
            <button type="submit">Add or replace</button>
          </form>
        {{else}}<p class="notice"><a href="{{.LoginURL}}">Sign in as an administrator</a> to add, replace, or delete workflow variables.</p>{{end}}
      {{else}}<p class="notice">Configure <code>spec.variables.configMapRef</code> before managing workflow variables.</p>{{end}}
    </section>
  </main>
</body>
</html>`

const dispatchPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Run workflow · Open Actions</title>
  <style>
    .required-marker{color:#f85149}.field-optional{color:#8b949e;font-weight:400}.form-hint{margin:0 0 18px}.field-hint,.input-default{margin:7px 0 0;font-size:12px;line-height:1.5;color:#8b949e}.input-default{max-height:96px;overflow:auto;overflow-wrap:anywhere}.input-default code{white-space:pre-wrap;font:12px ui-monospace,SFMono-Regular,Consolas,monospace;color:#c9d1d9}.input-name{flex-wrap:wrap}.input-name label{cursor:pointer}.input-name code{overflow-wrap:anywhere}
    :root{color-scheme:dark;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0d1117;color:#f0f6fc}*{box-sizing:border-box}body{margin:0;background:#0d1117;color:#f0f6fc;font-size:14px}a{color:#58a6ff;text-decoration:none}a:hover{text-decoration:underline}` + globalNavStyle + `.brand{display:flex;align-items:center;gap:10px;color:#f0f6fc;font-weight:600}.brand:hover{text-decoration:none}.brand-mark{display:grid;place-items:center;width:30px;height:30px;border:1px solid #30363d;border-radius:7px;color:#58a6ff;font-size:12px;font-weight:800}.page{width:min(900px,100%);margin:0 auto;padding:32px 32px 56px}.heading{margin-bottom:22px}.heading h1{margin:0 0 7px;font-size:24px}.muted,.hint{color:#8b949e;line-height:1.5}.panel{padding:22px;border:1px solid #30363d;border-radius:6px}.form-grid{display:grid;grid-template-columns:1fr 1fr;gap:18px}.field.full{grid-column:1/-1}.field label{display:block;margin-bottom:7px;font-size:13px;font-weight:600}.field input,.field select,.field textarea{width:100%;padding:7px 10px;border:1px solid #30363d;border-radius:6px;background:#0d1117;color:#f0f6fc;font:inherit}.field input,.field select{height:36px}.field textarea{min-height:72px;resize:vertical}.field input:focus,.field select:focus,.field textarea:focus{border-color:#2f81f7;outline:none;box-shadow:0 0 0 3px #2f81f74d}.ref{display:grid;grid-template-columns:120px 1fr;gap:10px}.inputs-heading{display:flex;align-items:center;justify-content:space-between;gap:16px;margin:28px 0 10px}.inputs-heading h2{margin:0;font-size:16px}.input-row{display:grid;grid-template-columns:minmax(220px,.75fr) minmax(260px,1fr);align-items:start;gap:10px;padding:12px 0;border-top:1px solid #21262d}.input-name{display:flex;align-items:center;gap:7px;margin-bottom:7px;font-size:13px;font-weight:600}.input-name code{font:600 13px ui-monospace,SFMono-Regular,Consolas,monospace}.input-type{padding:1px 6px;border:1px solid #30363d;border-radius:20px;color:#8b949e;font-size:11px;font-weight:400}.input-description{margin:0 0 9px;color:#8b949e;font-size:12px;line-height:1.5}.include-input{display:flex;align-items:center;gap:7px;color:#c9d1d9;font-size:12px}.include-input input{width:auto;height:auto;margin:0}.button{height:36px;padding:0 14px;border:1px solid #2ea043;border-radius:6px;background:#238636;color:#fff;font-weight:600;cursor:pointer}.button:hover{background:#2ea043}.button:disabled{opacity:.5;cursor:default}.button.secondary{border-color:#30363d;background:#21262d;color:#c9d1d9}.button.secondary:hover{background:#30363d}.submit{margin-top:24px}.notice{padding:16px;border:1px solid #30363d;border-radius:6px;background:#161b22;color:#c9d1d9}@media(max-width:800px){.topbar{padding:0 16px}}@media(max-width:680px){.page{padding:24px 16px}.form-grid{grid-template-columns:1fr}.field.full{grid-column:auto}.input-row{grid-template-columns:1fr}.ref{grid-template-columns:1fr}}
  </style>
</head>
<body>
  ` + globalNav + `
  <main class="page">
    <header class="heading"><h1>Run workflow</h1><div class="muted">Create a manual workflow run from a branch or tag.</div></header>
    {{if .Projects}}<form class="panel" method="post" action="/dispatch" autocomplete="off">
      <input type="hidden" name="csrf" value="{{.CSRFToken}}"><input type="hidden" name="request-id" value="{{.RequestID}}"><input type="hidden" id="loaded-selection" name="loaded-selection" value="{{if .InputsFromWorkflow}}{{.SelectionKey}}{{end}}">
      <p class="hint form-hint">Required fields are marked with an asterisk (<span class="required-marker">*</span>).</p>
      <div class="form-grid" id="workflow-selection">
        <div class="field full"><label for="project">Project <span class="required-marker" aria-hidden="true">*</span></label><select id="project" name="project" required>{{range .Projects}}<option value="{{.Value}}"{{if .Selected}} selected{{end}}>{{.Label}}</option>{{end}}</select></div>
        <div class="field"><label for="repository-owner">Repository owner <span class="required-marker" aria-hidden="true">*</span></label><input id="repository-owner" name="repository-owner" value="{{.RepositoryOwner}}" pattern="[A-Za-z0-9][A-Za-z0-9_-]*" maxlength="100" required></div>
        <div class="field"><label for="repository-name">Repository name <span class="required-marker" aria-hidden="true">*</span></label><input id="repository-name" name="repository-name" value="{{.RepositoryName}}" pattern="[A-Za-z0-9._-]+" maxlength="100" required></div>
        <div class="field full"><label for="revision">Commit SHA <span class="field-optional">(optional)</span></label><input id="revision" name="revision" value="{{.Revision}}" pattern="[0-9a-f]{40}" maxlength="40" aria-describedby="revision-hint" spellcheck="false"><p class="field-hint" id="revision-hint">Leave blank to use the latest commit on the selected branch or tag.</p></div>
        <div class="field full"><label for="ref-name">Branch or tag <span class="field-optional">(optional)</span></label><div class="ref"><select name="ref-type" aria-label="Git ref type"><option value="branch"{{if eq .RefType "branch"}} selected{{end}}>Branch</option><option value="tag"{{if eq .RefType "tag"}} selected{{end}}>Tag</option></select><input id="ref-name" name="ref-name" value="{{.RefName}}" maxlength="1013" aria-describedby="ref-hint" spellcheck="false"></div><p class="field-hint" id="ref-hint">Leave blank to use the repository's default branch.</p></div>
        <div class="field full"><label for="workflow-path">Workflow path <span class="required-marker" aria-hidden="true">*</span></label><input id="workflow-path" name="workflow-path" value="{{.WorkflowPath}}" maxlength="512" placeholder="e.g. .open-actions/workflows/deploy.yaml" spellcheck="false" required></div>
      </div>
      <button class="button secondary submit" type="submit" name="action" value="load" formnovalidate>Load workflow</button>
      <div class="inputs-heading"><div><h2>Inputs</h2><span class="hint" id="inputs-hint">{{if .InputsFromSnapshot}}Inputs from the source run. Load the workflow to see defaults at the latest commit.{{else if .InputsFromWorkflow}}Inputs declared by this workflow file. Unchecked inputs use workflow defaults when defined.{{else}}Load the workflow to see its inputs.{{end}}</span></div></div>
      <div id="inputs">{{if .InputsFromWorkflow}}{{range $index, $input := .Inputs}}<div class="input-row">
        <div><div class="input-name"><label for="workflow-input-{{$index}}"><code>{{$input.Name}}</code> {{if $input.Required}}<span class="required-marker" aria-hidden="true">*</span>{{else}}<span class="field-optional">(optional)</span>{{end}}</label><span class="input-type">{{$input.Type}}</span></div>{{if $input.Description}}<p class="input-description" id="workflow-input-{{$index}}-description">{{$input.Description}}</p>{{end}}{{if not $input.Required}}<label class="include-input"><input type="checkbox" data-input-toggle{{if $input.Included}} checked{{end}}>Include this input</label>{{end}}<input type="hidden" name="input-name" value="{{$input.Name}}" data-input-field{{if not $input.Included}} disabled{{end}}></div>
        <div class="field">{{if eq $input.Type "choice"}}<select id="workflow-input-{{$index}}" name="input-value" aria-describedby="workflow-input-{{$index}}-default{{if $input.Description}} workflow-input-{{$index}}-description{{end}}" data-input-field{{if not $input.Included}} disabled{{end}}{{if $input.Required}} required{{end}}>{{range $input.Options}}<option value="{{.}}"{{if eq . $input.Value}} selected{{end}}>{{.}}</option>{{end}}</select>{{else if eq $input.Type "boolean"}}<select id="workflow-input-{{$index}}" name="input-value" aria-describedby="workflow-input-{{$index}}-default{{if $input.Description}} workflow-input-{{$index}}-description{{end}}" data-input-field{{if not $input.Included}} disabled{{end}}{{if $input.Required}} required{{end}}><option value="false"{{if eq $input.Value "false"}} selected{{end}}>false</option><option value="true"{{if eq $input.Value "true"}} selected{{end}}>true</option></select>{{else}}<textarea id="workflow-input-{{$index}}" name="input-value" aria-describedby="workflow-input-{{$index}}-default{{if $input.Description}} workflow-input-{{$index}}-description{{end}}" maxlength="65535" data-input-field{{if not $input.Included}} disabled{{end}}{{if $input.Required}} required{{end}}>{{$input.Value}}</textarea>{{end}}<p class="input-default" id="workflow-input-{{$index}}-default">{{if $.InputsFromSnapshot}}Load workflow to see the current default.{{else if $input.HasDefault}}Default: {{if eq $input.Default ""}}(empty string){{else}}<code>{{$input.Default}}</code>{{end}}{{else}}No default{{end}}</p></div>
      </div>{{else}}<div class="hint">This workflow does not declare any inputs.</div>{{end}}{{end}}</div>
      <button class="button submit" id="run-workflow" type="submit"{{if not .InputsFromWorkflow}} disabled{{end}}>Run workflow</button>
    </form>{{else}}<p class="notice">No GitHub Projects are configured.</p>{{end}}
  </main>
  <script>
    const inputs=document.getElementById('inputs');
    for(const field of document.querySelectorAll('#workflow-selection input, #workflow-selection select')){
      const invalidate=()=>{
        document.getElementById('loaded-selection').value='';
        document.getElementById('run-workflow').disabled=true;
        inputs.replaceChildren();
        document.getElementById('inputs-hint').textContent='Load the workflow to see its inputs.';
      };
      field.addEventListener('input',invalidate);
      field.addEventListener('change',invalidate);
    }
    for(const toggle of document.querySelectorAll('[data-input-toggle]'))toggle.addEventListener('change',()=>{for(const field of toggle.closest('.input-row').querySelectorAll('[data-input-field]'))field.disabled=!toggle.checked});
  </script>
</body>
</html>`

const rerunTemplates = `{{define "rerun-icon"}}<svg aria-hidden="true" focusable="false" fill="currentColor" xmlns="http://www.w3.org/2000/svg" width="16" height="16" viewBox="0 0 16 16"><path d="M1.705 8.005a.75.75 0 0 1 .834.656 5.5 5.5 0 0 0 9.592 2.97l-1.204-1.204a.25.25 0 0 1 .177-.427h3.646a.25.25 0 0 1 .25.25v3.646a.25.25 0 0 1-.427.177l-1.38-1.38A7.002 7.002 0 0 1 1.05 8.84a.75.75 0 0 1 .656-.834ZM8 2.5a5.487 5.487 0 0 0-4.131 1.869l1.204 1.204A.25.25 0 0 1 4.896 6H1.25A.25.25 0 0 1 1 5.75V2.104a.25.25 0 0 1 .427-.177l1.38 1.38A7.002 7.002 0 0 1 14.95 7.16a.75.75 0 0 1-1.49.178A5.5 5.5 0 0 0 8 2.5Z"/></svg>{{end}}
{{define "run-rerun"}}{{if .URL}}
  {{if .CanRerun}}
    {{if .HasFailed}}<details class="rerun-menu">
      <summary class="rerun-action">{{template "rerun-icon"}} Re-run jobs <span class="rerun-caret" aria-hidden="true"></span></summary>
      <div class="rerun-options">
        <form method="post" action="{{.URL}}"><input type="hidden" name="csrf" value="{{.CSRFToken}}"><input type="hidden" name="jobs" value="failed"><button type="submit">Re-run failed jobs</button></form>
        <form method="post" action="{{.URL}}"><input type="hidden" name="csrf" value="{{.CSRFToken}}"><input type="hidden" name="jobs" value="all"><button type="submit">Re-run all jobs</button></form>
      </div>
    </details>{{else}}<form class="rerun-form" method="post" action="{{.URL}}"><input type="hidden" name="csrf" value="{{.CSRFToken}}"><input type="hidden" name="jobs" value="all"><button class="rerun-action" type="submit">{{template "rerun-icon"}} Re-run all jobs</button></form>{{end}}
  {{else}}<a class="rerun-action" href="{{.LoginURL}}">Sign in to re-run</a>{{end}}
{{end}}{{end}}
{{define "job-rerun"}}{{if .}}
  {{if .Run.CanRerun}}<form class="job-rerun-form" method="post" action="{{.Run.URL}}"><input type="hidden" name="csrf" value="{{.Run.CSRFToken}}"><input type="hidden" name="jobs" value="selected"><input type="hidden" name="job" value="{{.Name}}"><button class="job-rerun-button" type="submit" aria-label="Re-run job: {{.DisplayName}}" title="Re-run {{.DisplayName}} and its dependent jobs">{{template "rerun-icon"}}</button></form>{{else}}<a class="job-rerun-button" href="{{.Run.LoginURL}}" aria-label="Sign in to re-run job: {{.DisplayName}}" title="Sign in to re-run {{.DisplayName}}">{{template "rerun-icon"}}</a>{{end}}
{{end}}{{end}}`

const rerunStyles = `.rerun-form,.rerun-options form{margin:0}.rerun-action{display:inline-flex;align-items:center;gap:6px;height:34px;padding:0 12px;border:1px solid #30363d;border-radius:6px;background:#21262d;color:#f0f6fc;font:600 14px -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;white-space:nowrap;cursor:pointer}.rerun-action:hover{background:#30363d;text-decoration:none}.rerun-menu{position:relative}.rerun-menu>summary{list-style:none}.rerun-menu>summary::-webkit-details-marker{display:none}.rerun-caret{margin-left:4px;border:4px solid transparent;border-bottom:0;border-top-color:currentColor}.rerun-options{position:absolute;right:0;top:calc(100% + 6px);z-index:10;min-width:190px;padding:4px;border:1px solid #30363d;border-radius:6px;background:#161b22;box-shadow:0 8px 24px #01040966}.rerun-options button{display:block;width:100%;padding:8px 12px;border:0;border-radius:4px;background:transparent;color:#f0f6fc;font:inherit;text-align:left;white-space:nowrap;cursor:pointer}.rerun-options button:hover,.rerun-options button:focus-visible{background:#1f6feb}.job-rerun-form{margin:0}.job-rerun-button{display:grid;place-items:center;flex-shrink:0;width:28px;height:28px;padding:0;border:0;border-radius:6px;background:transparent;color:#8b949e;cursor:pointer}.job-rerun-button:hover{background:#21262d;color:#f0f6fc;text-decoration:none}@media(max-width:760px){.run-actions .rerun-menu{min-width:190px}.run-actions .rerun-options{left:0;right:auto}}`

const rerunScript = `<script>
  document.addEventListener('click',event=>{for(const menu of document.querySelectorAll('details.rerun-menu[open]')){if(!menu.contains(event.target))menu.open=false}});
  document.addEventListener('keydown',event=>{if(event.key!=='Escape')return;for(const menu of document.querySelectorAll('details.rerun-menu[open]')){menu.open=false;menu.querySelector('summary').focus()}});
</script>`

const runNavigationTemplate = `{{define "run-navigation"}}<div class="run-navigation">
  <div class="project-context">Project <a href="{{.ProjectURL}}">{{.Project}}</a></div>
  <nav class="breadcrumbs" aria-label="Workflow run"><a href="{{.RepositoryURL}}">{{.Repository}}</a><span>/</span><a href="{{.WorkflowURL}}" title="{{.WorkflowPath}}">{{.WorkflowName}}</a><span>/</span><a href="{{.RunURL}}">{{.RunLabel}}</a></nav>
</div>{{end}}`

const runNavigationStyles = `.run-navigation{min-width:0;margin-bottom:22px}.project-context{margin-bottom:8px;color:#8b949e;font-size:12px}.run-navigation .breadcrumbs{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:0;overflow-wrap:anywhere}.workflow-heading .run-navigation{margin-right:auto;margin-bottom:0}.workflow-path{overflow-wrap:anywhere}.side-name small{display:block;margin-top:3px;color:#8b949e;font-size:11px;white-space:normal;overflow-wrap:anywhere}.log-workflow-path{margin-bottom:20px;color:#8b949e}`

const runPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{{.WorkflowName}} · {{.RunLabel}} · {{.Repository}} · {{.WorkflowPath}} · {{.Project}} · Open Actions</title>
  <style>
    :root{color-scheme:dark;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0d1117;color:#f0f6fc}*{box-sizing:border-box}body{margin:0;background:#0d1117;color:#f0f6fc;font-size:14px}a{color:#58a6ff;text-decoration:none}a:hover{text-decoration:underline}` + globalNavStyle + `.brand{display:flex;align-items:center;gap:10px;color:#f0f6fc;font-weight:600}.brand:hover{text-decoration:none}.brand-mark{display:grid;place-items:center;width:30px;height:30px;border:1px solid #30363d;border-radius:7px;color:#58a6ff;font-size:12px;font-weight:800}.page{width:min(1180px,100%);margin:0 auto;padding:28px 32px 56px}.breadcrumbs{display:flex;align-items:center;gap:8px;margin-bottom:22px;color:#8b949e;font-size:14px}.breadcrumbs strong{color:#f0f6fc}.run-heading{display:flex;align-items:flex-start;justify-content:space-between;gap:24px;margin-bottom:22px}.run-heading h1{margin:0 0 8px;font-size:24px;font-weight:600;line-height:1.25;letter-spacing:-.01em}.run-actions{display:flex;gap:8px}.run-actions form{margin:0}.run-action{display:inline-flex;align-items:center;height:34px;padding:0 14px;border:1px solid #30363d;border-radius:6px;background:#21262d;color:#f0f6fc;font:600 14px -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;white-space:nowrap;cursor:pointer}.run-action:hover{background:#30363d;text-decoration:none}.run-action.danger{border-color:#f85149;background:#b62324}.run-action.danger:hover{background:#da3633}.muted{color:#8b949e}.workflow-path{overflow-wrap:anywhere}.summary{display:grid;grid-template-columns:auto 1fr;gap:14px;padding:20px;border:1px solid #30363d;border-radius:6px;background:#0d1117}.status-mark{display:grid;place-items:center;flex:0 0 auto;width:24px;height:24px;border:2px solid currentColor;border-radius:50%;font-size:14px;font-weight:800}.status-mark.succeeded{color:#3fb950}.status-mark.failed{color:#f85149}.status-mark.running,.status-mark.cancelling{color:#d29922;border-style:dashed}.status-mark.queued{color:#8b949e}.status-mark.succeeded::after{content:"✓"}.status-mark.failed::after{content:"×"}.status-mark.running::after,.status-mark.cancelling::after{content:""}.status-mark.queued::after{content:"·"}.summary-title{margin:1px 0 5px;font-size:16px;font-weight:600}.summary-meta{display:flex;flex-wrap:wrap;gap:6px 14px;color:#8b949e;font-size:13px}.summary-meta code{padding:2px 5px;border:1px solid #30363d;border-radius:5px;background:#161b22;color:#c9d1d9;font:12px ui-monospace,SFMono-Regular,Consolas,monospace}.section-title{display:flex;align-items:center;gap:8px;margin:30px 0 12px;font-size:16px;font-weight:600}.count{min-width:20px;padding:1px 6px;border-radius:20px;background:#30363d;color:#c9d1d9;font-size:12px;text-align:center}.workflow-file{overflow:hidden;border:1px solid #30363d;border-radius:6px}.workflow-file-header{padding:10px 16px;border-bottom:1px solid #30363d;background:#161b22}.workflow-file-header code{color:#c9d1d9;font:12px ui-monospace,SFMono-Regular,Consolas,monospace}.workflow-source{max-height:560px;margin:0;padding:16px;overflow:auto;background:#0d1117;color:#c9d1d9;font:12px/1.55 ui-monospace,SFMono-Regular,Consolas,"Liberation Mono",monospace;white-space:pre;tab-size:2}.jobs{overflow:hidden;border:1px solid #30363d;border-radius:6px}.job{display:grid;grid-template-columns:minmax(220px,1fr) 140px 180px 150px;align-items:center;min-height:68px;padding:12px 16px;border-bottom:1px solid #21262d}.job:last-child{border-bottom:0}.job:hover{background:#161b2266}.job-link{display:flex;align-items:center;gap:12px;min-width:0;color:#f0f6fc;font-weight:600}.job-link:hover{color:#58a6ff;text-decoration:none}.job-status{width:18px;height:18px;font-size:11px}.job-name{min-width:0}.job-name span{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.job-name small{display:block;margin-top:3px;color:#8b949e;font-weight:400}.cell{color:#8b949e;font-size:13px}.status-text{color:#c9d1d9}.duration{font-variant-numeric:tabular-nums;white-space:nowrap}.empty{padding:32px;text-align:center;color:#8b949e}@media(max-width:800px){.topbar{padding:0 16px}}@media(max-width:760px){.page{padding:22px 16px 40px}.run-heading{display:block}.run-actions{margin-top:16px;flex-wrap:wrap}.summary{padding:16px}.workflow-source{padding:12px}.job{grid-template-columns:minmax(0,1fr) auto;column-gap:8px;row-gap:4px}.job-link{grid-row:span 2}.job .runner{display:none}.job .status-text,.job .duration{text-align:right}}
` + rerunStyles + runNavigationStyles + `
  </style>
</head>
<body>
  ` + globalNav + `
  <main class="page">
    <div data-refresh="run">
    {{template "run-navigation" .}}
    <div class="run-heading">
      <div><h1>{{.WorkflowName}}</h1><div class="muted workflow-path">{{.WorkflowPath}}</div></div>
      <div class="run-actions">{{if .DispatchURL}}<a class="run-action" href="{{.DispatchURL}}">Run workflow</a>{{end}}{{if .ApproveURL}}{{if .CanApprove}}<form method="post" action="{{.ApproveURL}}" onsubmit="return confirm('Approve this exact pull request revision to run?')"><input type="hidden" name="csrf" value="{{.CSRFToken}}"><button class="run-action" type="submit">Approve workflow</button></form>{{else}}<a class="run-action" href="{{.LoginURL}}">Sign in to approve</a>{{end}}{{end}}{{if .CancelURL}}{{if .CanCancel}}<form method="post" action="{{.CancelURL}}" onsubmit="return confirm('Cancel this workflow run?')"><input type="hidden" name="csrf" value="{{.CSRFToken}}"><button class="run-action danger" type="submit">Cancel workflow</button></form>{{else}}<a class="run-action" href="{{.LoginURL}}">Sign in to cancel</a>{{end}}{{else}}{{template "run-rerun" .Rerun}}{{end}}</div>
    </div>
    <section class="summary" aria-label="Workflow run summary">
      <span class="status-mark {{.StatusClass}}" aria-hidden="true"></span>
      <div>
        <div class="summary-title">Workflow run {{.Status}}</div>
        <div class="summary-meta"><span>{{.RefName}}</span><code title="{{.Revision}}">{{.ShortRevision}}</code>{{if .Started}}<time data-time="{{.Started}}">{{.Started}}</time>{{end}}<span data-duration="{{.RunURL}}" title="Workflow run duration">{{.Duration}}</span></div>
      </div>
    </section>
    {{if .ValidationError}}<h2 class="section-title">Workflow validation failed</h2>
    <section class="workflow-file" aria-label="Workflow validation error"><pre class="workflow-source">{{.ValidationError}}</pre></section>{{end}}
    <h2 class="section-title">Jobs <span class="count">{{len .Jobs}}</span></h2>
    <section class="jobs" aria-label="Jobs">
      {{range .Jobs}}<div class="job">
        <a class="job-link" href="{{.URL}}"><span class="status-mark job-status {{.StatusClass}}" aria-hidden="true"></span><span class="job-name"><span>{{.DisplayName}}</span>{{if ne .DisplayName .ID}}<small>{{.ID}}</small>{{end}}</span></a>
        <span class="cell status-text">{{.Status}}</span><span class="cell runner">{{if .Runner}}{{.Runner}}{{else}}—{{end}}</span><span class="cell duration" data-duration="{{.Name}}" title="Job duration">{{.Duration}}</span>
      </div>{{else}}<div class="empty">No jobs have been created.</div>{{end}}
    </section>
    </div>
    <h2 class="section-title">Workflow file</h2>
    <section class="workflow-file" aria-label="Workflow file">
      {{if .HasWorkflowFile}}<div class="workflow-file-header"><code>{{.WorkflowPath}}</code></div><pre class="workflow-source"><code>{{.WorkflowFile}}</code></pre>{{else}}<div class="empty">The workflow file is not available for this run.</div>{{end}}
    </section>
  </main>
  <script>for(const element of document.querySelectorAll('[data-time]')){const date=new Date(element.dataset.time);if(!Number.isNaN(date.valueOf()))element.textContent=new Intl.DateTimeFormat(undefined,{dateStyle:'medium',timeStyle:'short'}).format(date)}</script>
` + durationScript + `
` + rerunScript + `
</body>
</html>` + rerunTemplates + runNavigationTemplate

const refreshInteractionScript = `function refreshInteractionActive(sections) {
      const selection = window.getSelection();
      for (const section of sections) {
        if (section.contains(document.activeElement)) return true;
        if (selection && !selection.isCollapsed) {
          for (let index = 0; index < selection.rangeCount; index++) {
            if (selection.getRangeAt(index).intersectsNode(section)) return true;
          }
        }
      }
      return false;
    }`

const durationScript = `<script>
    ` + refreshInteractionScript + `
    function formatDuration(seconds) {
      if (seconds >= 3600) return Math.floor(seconds / 3600) + 'h ' + Math.floor(seconds % 3600 / 60) + 'm ' + seconds % 60 + 's';
      if (seconds >= 60) return Math.floor(seconds / 60) + 'm ' + seconds % 60 + 's';
      return seconds + 's';
    }
    function trackDurations(durations, durationURL) {
      let updatedAt = performance.now();
      let displayedStatuses = JSON.stringify(durations.statuses);
      let stopped = false;
      let timer;
      let refreshTimer;
      const stop = () => { stopped = true; clearInterval(timer); clearTimeout(refreshTimer); };
      function renderDurations() {
        const elapsed = Math.floor((performance.now() - updatedAt) / 1000);
        for (const element of document.querySelectorAll('[data-duration]')) {
          const duration = durations.values[element.dataset.duration];
          element.textContent = duration && duration.seconds !== null
            ? formatDuration(duration.seconds + (duration.running ? elapsed : 0)) : '—';
        }
      }
      async function refreshStatuses() {
        const statuses = JSON.stringify(durations.statuses);
        if (statuses === displayedStatuses) return;
        const sections = document.querySelectorAll('[data-refresh]');
        if (sections.length) {
          if (refreshInteractionActive(sections)) return;
          const response = await fetch(location.pathname + location.search, {cache: 'no-store'});
          if (!response.ok) throw new Error('Unable to refresh workflow status');
          const page = new DOMParser().parseFromString(await response.text(), 'text/html');
          if (stopped || refreshInteractionActive(sections)) return;
          const replacements = Array.from(sections, section => page.querySelector('[data-refresh="' + section.dataset.refresh + '"]'));
          if (replacements.some(section => !section)) throw new Error('Missing workflow status sections');
          sections.forEach((section, index) => section.replaceWith(replacements[index]));
          for (const element of document.querySelectorAll('[data-time]')) {
            const date = new Date(element.dataset.time);
            if (!Number.isNaN(date.valueOf())) element.textContent = new Intl.DateTimeFormat(undefined, {dateStyle: 'medium', timeStyle: 'short'}).format(date);
          }
          renderDurations();
        } else {
          for (const element of document.querySelectorAll('[data-status]')) {
            const status = durations.statuses[element.dataset.status];
            if (status) element.textContent = status.label;
          }
          for (const element of document.querySelectorAll('[data-status-class]')) {
            const status = durations.statuses[element.dataset.statusClass];
            if (status) element.className = 'status-mark ' + status.class;
          }
        }
        displayedStatuses = statuses;
      }
      renderDurations();
      if (!durations.active) return stop;
      timer = setInterval(renderDurations, 1000);
      async function refreshDurations() {
        try {
          const response = await fetch(durationURL, {cache: 'no-store'});
          if (response.ok) {
            const data = await response.json();
            if (stopped) return;
            durations = data;
            updatedAt = performance.now();
            renderDurations();
            await refreshStatuses();
          }
        } catch (_) {
          // Retry status updates even when the run completed during a connection failure.
        }
        if (stopped) return;
        if (durations.active || JSON.stringify(durations.statuses) !== displayedStatuses) refreshTimer = setTimeout(refreshDurations, 5000);
        else clearInterval(timer);
      }
      refreshTimer = setTimeout(refreshDurations, 5000);
      return stop;
    }
    const durationURL = {{.DurationsURL}};
    let stopDurationTracking = trackDurations({{.Durations}}, durationURL);
  </script>`

const logPageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{{.JobName}} · {{.WorkflowName}} · {{.RunLabel}} · {{.Repository}} · {{.WorkflowPath}} · {{.Project}} · Open Actions</title>
  <style>
    .group-status.skipped{color:#8b949e}.group-status.skipped::after{content:"−"}
    :root{color-scheme:dark;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#0d1117;color:#f0f6fc}*{box-sizing:border-box}body{margin:0;background:#0d1117;color:#f0f6fc;font-size:14px}a{color:#58a6ff;text-decoration:none}a:hover{text-decoration:underline}` + globalNavStyle + `.brand{display:flex;align-items:center;gap:10px;color:#f0f6fc;font-weight:600}.brand:hover{text-decoration:none}.brand-mark{display:grid;place-items:center;width:30px;height:30px;border:1px solid #30363d;border-radius:7px;color:#58a6ff;font-size:12px;font-weight:800}.page{width:min(1440px,100%);margin:0 auto;padding:24px 32px 56px}.breadcrumbs{display:flex;align-items:center;gap:8px;margin-bottom:22px;color:#8b949e}.breadcrumbs strong{color:#f0f6fc}.layout{display:grid;grid-template-columns:260px minmax(0,1fr);gap:24px}.sidebar{min-width:0}.sidebar-title{margin:0 0 8px;padding:0 8px;color:#8b949e;font-size:12px;font-weight:600;text-transform:uppercase;letter-spacing:.05em}.summary-link,.side-job{display:flex;align-items:center;gap:9px;min-height:40px;padding:8px;border-radius:6px;color:#c9d1d9}.summary-link:hover,.side-job:hover{background:#161b22;text-decoration:none}.side-job-row.selected{background:#1f6feb26;color:#f0f6fc;font-weight:600}.side-dot{display:grid;place-items:center;width:17px;height:17px;flex:0 0 auto;border:2px solid currentColor;border-radius:50%;font-size:10px}.side-dot.succeeded{color:#3fb950}.side-dot.failed{color:#f85149}.side-dot.running{color:#d29922;border-style:dashed}.side-dot.queued{color:#8b949e}.side-dot.succeeded::after{content:"✓"}.side-dot.failed::after{content:"×"}.side-dot.queued::after{content:"·"}.side-duration{margin-left:auto;flex-shrink:0;color:#8b949e;font-size:12px;font-weight:400;font-variant-numeric:tabular-nums;white-space:nowrap}.side-name{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.job-header{display:flex;flex-wrap:wrap;align-items:flex-start;justify-content:space-between;gap:16px;margin-bottom:16px}.job-header h1{margin:0 0 6px;font-size:20px;line-height:1.3}.job-meta{display:flex;flex-wrap:wrap;gap:6px 14px;color:#8b949e;font-size:13px}.job-meta code{color:#c9d1d9;font:12px ui-monospace,SFMono-Regular,Consolas,monospace}.state-pill{display:flex;align-items:center;gap:7px;white-space:nowrap;color:#8b949e;font-size:13px}.pulse{width:8px;height:8px;border-radius:50%;background:#8b949e}.state-pill.live .pulse{background:#3fb950;box-shadow:0 0 0 4px #23863633}.toolbar{display:flex;align-items:center;justify-content:space-between;gap:14px;min-height:44px;padding:7px 12px;border:1px solid #30363d;border-bottom:0;border-radius:6px 6px 0 0;background:#161b22}.toolbar-title{font-size:13px;font-weight:600}.controls{display:flex;align-items:center;gap:16px;color:#8b949e;font-size:12px}.control{display:flex;align-items:center;gap:6px;cursor:pointer}.control input{accent-color:#2f81f7}.log-shell{min-height:340px;overflow:hidden;border:1px solid #30363d;border-radius:0 0 6px 6px;background:#0d1117}.log{padding:8px 0 16px;color:#c9d1d9;font:12px/1.65 ui-monospace,SFMono-Regular,Consolas,"Liberation Mono",monospace}.placeholder{padding:28px 20px;color:#8b949e;text-align:center;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}.log-cluster{contain:layout style}.log-cluster.virtual{overflow:hidden}.log-line{display:grid;grid-template-columns:auto auto minmax(0,1fr);min-height:20px;padding:0 16px;white-space:pre-wrap;overflow-wrap:anywhere}.show-time .log-line{grid-template-columns:auto auto auto minmax(0,1fr)}.line-number{width:42px;padding-right:14px;color:#484f58;text-align:right;white-space:nowrap;user-select:none}.line-time{display:none;width:178px;padding-right:12px;color:#6e7681;white-space:nowrap}.show-time .line-time{display:block}.line-icon{display:inline-block;width:16px;margin-right:2px;color:#8b949e;text-align:center}.line-text{min-width:0}.line-expand{margin:0 8px;padding:1px 6px;border:1px solid #30363d;border-radius:4px;background:#161b22;color:#58a6ff;font:inherit;cursor:pointer}.line-expand:hover{background:#21262d}.log-line.runner{color:#8b949e}.log-line.command{color:#79c0ff}.log-line.input,.log-line.step-output{color:#8b949e;background:#161b224d}.metadata-key{color:#79c0ff}.log-line.debug{color:#8b949e}.log-line.notice{color:#58a6ff;background:#388bfd1a}.log-line.warning{color:#d29922;background:#bb800926}.log-line.error{color:#ff7b72;background:#f8514926}.annotation{display:block;color:#8b949e;font-size:11px}.log-group{border-top:1px solid #21262d;border-bottom:1px solid #21262d;background:#0d1117}.log-group+.log-group{border-top:0}.log-group>summary{display:flex;align-items:center;min-height:42px;padding:8px 16px;cursor:pointer;background:#161b22;color:#f0f6fc;font:600 13px -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;list-style:none}.log-group>summary::-webkit-details-marker{display:none}.log-group>summary::before{content:"›";width:18px;color:#8b949e;font-size:18px;transform:rotate(0);transition:transform .1s}.log-group[open]>summary::before{transform:rotate(90deg)}.group-status{display:grid;place-items:center;flex:0 0 auto;width:17px;height:17px;margin-right:8px;border:2px solid currentColor;border-radius:50%;font-size:10px;font-weight:800}.group-status.running{color:#d29922;border-style:dashed}.group-status.success{color:#3fb950}.group-status.failure{color:#f85149}.group-status.cancelled{color:#8b949e}.group-status.success::after{content:"✓"}.group-status.failure::after{content:"×"}.group-status.cancelled::after{content:"−"}.group-label{flex:1;min-width:0;overflow-wrap:anywhere}.group-duration{margin-left:16px;flex-shrink:0;color:#8b949e;font-size:12px;font-weight:400;font-variant-numeric:tabular-nums;white-space:nowrap}.group-time{display:none;margin-left:16px;color:#6e7681;font:11px ui-monospace,SFMono-Regular,Consolas,monospace}.show-time .group-time{display:block}.log-group .log-group{margin:4px 16px;border:1px solid #30363d;border-radius:5px}@media(max-width:800px){.topbar{padding:0 16px}.page{padding:20px 12px 40px}.layout{grid-template-columns:1fr}.sidebar{display:none}.job-header{padding:0 4px}.job-meta .optional{display:none}.toolbar{align-items:flex-start}.controls{gap:10px;flex-wrap:wrap;justify-content:flex-end}.log-line{padding:0 8px}.show-time .log-line{grid-template-columns:auto auto minmax(0,1fr)}.line-number{width:34px;padding-right:9px}.show-time .line-time{display:none}.show-time .group-time{display:none}}
    .workflow-heading{display:flex;align-items:center;justify-content:flex-end;flex-wrap:wrap;gap:12px;margin-bottom:22px}.workflow-heading .breadcrumbs{margin-bottom:0;margin-right:auto}.side-job-row{display:flex;align-items:center;gap:4px;border-radius:6px}.side-job{flex:1;min-width:0}.side-job-row.selected .side-job{color:#f0f6fc}.job-title{display:flex;align-items:center;gap:8px;margin-bottom:6px}.job-title h1{margin:0}.mobile-job-rerun{display:none}@media(max-width:800px){.mobile-job-rerun{display:block}}
` + rerunStyles + runNavigationStyles + `
  </style>
</head>
<body data-stream-url="{{.StreamURL}}">
  ` + globalNav + `
  <main class="page">
    <div class="workflow-heading" data-refresh="heading">{{template "run-navigation" .}}{{template "run-rerun" .Rerun}}</div>
    <div class="workflow-path log-workflow-path">{{.WorkflowPath}}</div>
    <div class="layout">
      <aside class="sidebar" aria-label="Workflow jobs" data-refresh="jobs">
        <a class="summary-link" href="{{.RunURL}}">← Run summary</a>
        <h2 class="sidebar-title">Jobs</h2>
        {{range .Jobs}}<div class="side-job-row{{if .Selected}} selected{{end}}"><a class="side-job" href="{{.URL}}"><span class="side-dot {{.StatusClass}}" aria-hidden="true"></span><span class="side-name">{{.DisplayName}}{{if ne .DisplayName .ID}}<small>{{.ID}}</small>{{end}}</span><span class="side-duration" data-duration="{{.Name}}" title="Job duration">{{.Duration}}</span></a>{{template "job-rerun" .Rerun}}</div>{{end}}
      </aside>
      <section>
        <header class="job-header">
          <div data-refresh="job"><div class="job-title"><h1>{{.JobName}}</h1><div class="mobile-job-rerun">{{template "job-rerun" .JobRerun}}</div></div><div class="job-meta">{{if ne .JobName .JobID}}<code>{{.JobID}}</code>{{end}}<span>{{.Status}}</span><span>{{.Runner}}</span><span data-duration="{{.JobResourceName}}" title="Job duration">{{.Duration}}</span><code class="optional">{{.ShortRevision}}</code></div></div>
          <div class="state-pill live" id="state-pill"><span class="pulse" aria-hidden="true"></span><span id="state" aria-live="polite">Connecting…</span></div>
        </header>
        <div class="toolbar">
          <span class="toolbar-title">Runner logs</span>
          <div class="controls">
            <label class="control"><input id="time-toggle" type="checkbox"> Show timestamps</label>
          </div>
        </div>
        <div class="log-shell"><div class="placeholder" id="placeholder">Waiting for log output…</div><div class="log" id="logs" role="log" aria-live="off"></div></div>
      </section>
    </div>
  </main>
` + durationScript + `
  <script>
    const output=document.getElementById('logs');const placeholder=document.getElementById('placeholder');const state=document.getElementById('state');const statePill=document.getElementById('state-pill');const timeToggle=document.getElementById('time-toggle');
    const clusterSize=50;const renderEntryLimit=500;const maxRenderedClusters=80;const overscan=1200;const maxRenderedLineCharacters=4096;
    const containers=[{body:output,scope:'root',cluster:null}];const clusters=[];const clusterByElement=new WeakMap();const renderedClusters=new Set();
    let lineNumber=0;let received=false;let queuedEntries=[];let queueIndex=0;let renderScheduled=false;let streamEnded=false;
    const timestamp=value=>{if(!value)return '';const date=new Date(value);return Number.isNaN(date.valueOf())?value:date.toLocaleTimeString(undefined,{hour12:false,hour:'2-digit',minute:'2-digit',second:'2-digit',fractionalSecondDigits:3})};
    const iconFor=kind=>({debug:'◆',notice:'●',warning:'▲',error:'✕',runner:'›',command:'$',input:'↳','step-output':'↳'})[kind]||'';
    const conclusionLabel=value=>({success:'Succeeded',failure:'Failed',cancelled:'Cancelled',skipped:'Skipped'})[value]||'Running';
    function setGroupConclusion(container,conclusion){const mark=container.status;if(!mark)return;mark.className='group-status '+conclusion;mark.setAttribute('aria-label',conclusionLabel(conclusion));mark.title=conclusionLabel(conclusion)}
    function renderStepDuration(container,end){if(!container.duration)return;const seconds=Math.max(0,Math.floor((end-container.startedAt)/1000));container.duration.textContent=Number.isFinite(seconds)?formatDuration(seconds):'—'}
    function refreshStepDurations(){const end=streamEnded?NaN:Date.now();for(const container of containers)renderStepDuration(container,end)}
    function closeGroups(index,endTime){for(let i=index;i<containers.length;i++)renderStepDuration(containers[i],i===index?Date.parse(endTime):NaN);containers.length=index}
    function endStepDurations(){streamEnded=true;clearInterval(stepDurationTimer);refreshStepDurations()}
    const stepDurationTimer=setInterval(refreshStepDurations,1000);
    function logPreview(value){const text=value||'';if(text.length<=maxRenderedLineCharacters)return text;let end=maxRenderedLineCharacters;const finalCode=text.charCodeAt(end-1);if(finalCode>=0xd800&&finalCode<=0xdbff)end--;return text.slice(0,end)}
    function appendLogPart(target,part,text){const span=document.createElement('span');span.textContent=text;if(part.foreground)span.style.color=part.foreground;if(part.background)span.style.backgroundColor=part.background;if(part.bold)span.style.fontWeight='700';if(part.dim)span.style.opacity='.65';if(part.italic)span.style.fontStyle='italic';const decoration=[];if(part.underline)decoration.push('underline');if(part.strike)decoration.push('line-through');if(decoration.length)span.style.textDecorationLine=decoration.join(' ');target.append(span)}
    function appendLogText(target,entry,preview){
      const value=preview?logPreview(entry.text):entry.text||'';if(!entry.parts){target.append(document.createTextNode(value));return}
      let remaining=value.length;for(const part of entry.parts){if(remaining===0)break;const text=(part.text||'').slice(0,remaining);appendLogPart(target,part,text);remaining-=text.length}
    }
    function renderLogText(target,record){
      target.replaceChildren();const value=record.entry.text||'';if(value.length<=maxRenderedLineCharacters){appendLogText(target,record.entry,false);return}
      const button=document.createElement('button');button.type='button';button.className='line-expand';button.textContent=record.expanded?'Collapse line':'Show full line ('+(value.length-logPreview(value).length).toLocaleString()+' more characters)';button.addEventListener('click',()=>{record.expanded=!record.expanded;renderLogText(target,record)});
      if(record.expanded){target.append(button,document.createElement('br'));appendLogText(target,record.entry,false)}else{appendLogText(target,record.entry,true);target.append(button)}
    }
    function createLine(record){
      const entry=record.entry;const line=document.createElement('div');line.className='log-line '+entry.kind;
      const number=document.createElement('span');number.className='line-number';number.textContent=String(record.number);
      const time=document.createElement('span');time.className='line-time';time.textContent=timestamp(entry.time);
      const icon=document.createElement('span');icon.className='line-icon';icon.textContent=iconFor(entry.kind);
      const text=document.createElement('span');text.className='line-text';const content=document.createElement('span');text.append(content);
      if(entry.kind==='input'||entry.kind==='step-output'){const key=document.createElement('span');key.className='metadata-key';key.textContent=(entry.kind==='input'?'with ':'output ')+(entry.text||'');content.append(key)}else{renderLogText(content,record)}
      if(entry.properties){const detail=[];if(entry.properties.title)detail.push(entry.properties.title);let location=entry.properties.file||'';if(entry.properties.line)location+=(location?':':'line ')+entry.properties.line;if(entry.properties.col)location+=':'+entry.properties.col;if(entry.properties.endline){location+='-'+entry.properties.endline;if(entry.properties.endcolumn)location+=':'+entry.properties.endcolumn}else if(entry.properties.endcolumn){location+='-'+entry.properties.endcolumn}if(location)detail.push(location);if(detail.length){const annotation=document.createElement('small');annotation.className='annotation';annotation.textContent=detail.join(' · ');text.append(document.createElement('br'),annotation)}}
      line.append(number,time,icon,text);return line;
    }
    function charactersPerLine(){const reserved=timeToggle.checked?260:85;return Math.max(20,Math.floor(Math.max(160,output.clientWidth-reserved)/7.2))}
    function estimateClusterHeight(cluster){
      const width=charactersPerLine();let height=0;
      for(const record of cluster.records){const entry=record.entry;let text=record.expanded?entry.text||'':logPreview(entry.text);if(entry.kind==='input'||entry.kind==='step-output')text=(entry.kind==='input'?'with ':'output ')+text;let rows=0;for(const part of text.split('\n'))rows+=Math.max(1,Math.ceil(Math.max(1,part.length)/width));if(entry.properties&&(entry.properties.title||entry.properties.file||entry.properties.line))rows++;height+=Math.max(20,rows*19.8)}
      return height;
    }
    function updateClusterEstimate(cluster){if(cluster.rendered)return;cluster.height=estimateClusterHeight(cluster);cluster.element.style.height=cluster.height+'px'}
    function renderClusters(values){
      for(const cluster of values){if(cluster.rendered)continue;const fragment=document.createDocumentFragment();for(const record of cluster.records)fragment.append(createLine(record));cluster.element.replaceChildren(fragment);cluster.element.style.height='';cluster.element.classList.remove('virtual');cluster.rendered=true;renderedClusters.add(cluster)}
    }
    function virtualizeClusters(values){
      const candidates=Array.from(new Set(values)).filter(cluster=>cluster.rendered);if(!candidates.length)return;
      const heights=candidates.map(cluster=>cluster.element.getBoundingClientRect().height||estimateClusterHeight(cluster));
      for(let index=0;index<candidates.length;index++){const cluster=candidates[index];cluster.height=heights[index];cluster.element.replaceChildren();cluster.element.style.height=cluster.height+'px';cluster.element.classList.add('virtual');cluster.rendered=false;renderedClusters.delete(cluster)}
    }
    function selectionActive(){const selection=window.getSelection();return Boolean(selection&&!selection.isCollapsed)}
    function clustersIn(details){const values=[];for(const element of details.querySelectorAll('.log-cluster')){const cluster=clusterByElement.get(element);if(cluster)values.push(cluster)}return values}
    function renderVisibleClusters(details){
      const values=[];for(const cluster of clustersIn(details)){if(cluster.rendered)continue;const bounds=cluster.element.getBoundingClientRect();if(bounds.bottom>=-overscan&&bounds.top<=window.innerHeight+overscan)values.push(cluster)}renderClusters(values);
    }
    function trimRenderedClusters(){
      if(renderedClusters.size<=maxRenderedClusters||selectionActive())return;const candidates=[];
      for(const cluster of renderedClusters){const bounds=cluster.element.getBoundingClientRect();if(bounds.bottom < -overscan||bounds.top > window.innerHeight+overscan)candidates.push(cluster);if(renderedClusters.size-candidates.length<=maxRenderedClusters)break}
      virtualizeClusters(candidates);
    }
    function createAppender(){
      const fragments=new Map();
      return {append(parent,node){let fragment=fragments.get(parent);if(!fragment){fragment=document.createDocumentFragment();fragments.set(parent,fragment)}fragment.append(node)},commit(){const values=Array.from(fragments.entries());for(let index=values.length-1;index>=0;index--)values[index][0].append(values[index][1])}};
    }
    function createCluster(container,appender,rendered){
      const element=document.createElement('div');element.className='log-cluster'+(rendered?'':' virtual');const cluster={element,records:[],rendered,height:0};container.cluster=cluster;clusters.push(cluster);clusterByElement.set(element,cluster);if(rendered)renderedClusters.add(cluster);appender.append(container.body,element);clusterObserver.observe(element);return cluster;
    }
    function addEntry(entry,appender,renderNewClusters,groupsToCollapse){
      if(entry.kind==='group'){
        if(entry.scope==='workflow')closeGroups(1);const parent=containers[containers.length-1];parent.cluster=null;
        const details=document.createElement('details');details.className='log-group';details.open=!entry.conclusion;
        const summary=document.createElement('summary');const label=document.createElement('span');label.className='group-label';if(entry.text)appendLogText(label,entry);else label.textContent='Log group';
        let status;if(entry.scope==='workflow'){status=document.createElement('span');status.className='group-status running';status.setAttribute('aria-label','Running');status.title='Running';summary.append(status)}summary.append(label);
        if(entry.time){const time=document.createElement('span');time.className='group-time';time.textContent=timestamp(entry.time);summary.append(time)}
        let duration;if(entry.scope==='workflow'||entry.scope==='composite'){duration=document.createElement('span');duration.className='group-duration';duration.title='Step duration';duration.textContent='—';summary.append(duration)}
        const body=document.createElement('div');details.append(summary,body);details.addEventListener('toggle',()=>{if(details.open)requestAnimationFrame(()=>renderVisibleClusters(details));else if(!selectionActive())virtualizeClusters(clustersIn(details))});appender.append(parent.body,details);const container={body,details,status,duration,startedAt:Date.parse(entry.time),scope:entry.scope||'command',cluster:null};if(entry.conclusion){setGroupConclusion(container,entry.conclusion);return}containers.push(container);return;
      }
      if(entry.kind==='endgroup'){for(let index=containers.length-1;index>0;index--){if(containers[index].scope===entry.scope){const container=containers[index];closeGroups(index,entry.time);if(entry.conclusion)setGroupConclusion(container,entry.conclusion);if(entry.scope==='workflow'&&entry.conclusion==='success')groupsToCollapse.push(container);containers[containers.length-1].cluster=null;break}}return}
      const container=containers[containers.length-1];let cluster=container.cluster;if(!cluster||cluster.records.length===clusterSize)cluster=createCluster(container,appender,renderNewClusters);
      const record={entry,number:++lineNumber,expanded:false};cluster.records.push(record);if(cluster.rendered)appender.append(cluster.element,createLine(record));else updateClusterEstimate(cluster);
    }
    function refreshVirtualEstimates(){for(const cluster of clusters)updateClusterEstimate(cluster)}
    function flushEntries(){
      renderScheduled=false;if(queueIndex===queuedEntries.length)return;const pinned=window.innerHeight+window.scrollY>=document.documentElement.scrollHeight-80;const appender=createAppender();const groupsToCollapse=[];const end=Math.min(queueIndex+renderEntryLimit,queuedEntries.length);
      while(queueIndex<end)addEntry(queuedEntries[queueIndex++],appender,pinned,groupsToCollapse);appender.commit();refreshStepDurations();
      for(const container of groupsToCollapse){virtualizeClusters(clustersIn(container.details));container.details.open=false}
      trimRenderedClusters();if(pinned)window.scrollTo(0,document.documentElement.scrollHeight);
      if(queueIndex<queuedEntries.length){if(queueIndex>=5000){queuedEntries=queuedEntries.slice(queueIndex);queueIndex=0}scheduleRender()}else{queuedEntries=[];queueIndex=0}
    }
    function scheduleRender(){if(renderScheduled)return;renderScheduled=true;requestAnimationFrame(flushEntries)}
    function receive(entries){if(!received){placeholder.hidden=true;received=true}if(!Array.isArray(entries))entries=[entries];for(const entry of entries)queuedEntries.push(entry);scheduleRender()}
    const clusterObserver=new IntersectionObserver(entries=>{const show=[];const hide=[];for(const item of entries){const cluster=clusterByElement.get(item.target);if(!cluster)continue;if(item.isIntersecting)show.push(cluster);else if(cluster.rendered)hide.push(cluster)}renderClusters(show);if(!selectionActive())virtualizeClusters(hide);trimRenderedClusters()},{rootMargin:overscan+'px 0px'});
    timeToggle.addEventListener('change',()=>{output.classList.toggle('show-time',timeToggle.checked);requestAnimationFrame(refreshVirtualEstimates)});
    let resizeFrame=0;window.addEventListener('resize',()=>{cancelAnimationFrame(resizeFrame);resizeFrame=requestAnimationFrame(refreshVirtualEstimates)});
    const source=new EventSource(document.body.dataset.streamUrl);
    source.addEventListener('status',event=>{state.textContent=JSON.parse(event.data)});
    source.addEventListener('log',event=>receive(JSON.parse(event.data)));
    source.addEventListener('end',event=>{state.textContent=JSON.parse(event.data);statePill.classList.remove('live');source.close();endStepDurations()});
    source.addEventListener('error',event=>{if(event.data){state.textContent=JSON.parse(event.data);statePill.classList.remove('live');source.close();endStepDurations()}else{state.textContent='Connection lost; retrying…'}});
  </script>
` + rerunScript + `
</body>
</html>` + rerunTemplates + runNavigationTemplate
