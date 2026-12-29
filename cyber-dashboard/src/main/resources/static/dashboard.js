const liveBtn = document.querySelector('#liveToggle');
if (liveBtn) {
  let live = localStorage.getItem('cyber_live_refresh') !== 'false';
  const renderLive = () => {
    liveBtn.setAttribute('aria-pressed', String(live));
    liveBtn.querySelector('span').textContent = live ? 'Live (5s)' : 'Auto-refresh off';
  };
  renderLive();
  liveBtn.addEventListener('click', () => {
    live = !live;
    localStorage.setItem('cyber_live_refresh', String(live));
    renderLive();
  });
  setInterval(() => {
    const active = document.activeElement;
    const busy = active && (active.name === 'q' || active.tagName === 'SELECT');
    if (live && !busy && !document.hidden) location.reload();
  }, 5000);
}

const form = document.querySelector('#filters');
form.addEventListener('change', e => {
  if (e.target.matches('select')) form.requestSubmit();
});
document.querySelectorAll('.action').forEach(select => {
  select.addEventListener('change', async () => {
    select.disabled = true;
    try {
      const response = await fetch('/alerts/' + select.dataset.id + '/status', {
        method: 'POST',
        headers: {'X-Requested-With': 'Dashboard'},
        body: new URLSearchParams({status: select.value})
      });
      if (!response.ok) throw new Error();
      location.reload();
    } catch {
      select.selectedIndex = 0;
      select.disabled = false;
      alert('Status update failed. Refresh and try again.');
    }
  });
});

if (typeof distribution !== 'undefined') {
  const {high, medium, clusters} = distribution;
  const bars = document.querySelector('#cluster');
  if (!window.Chart) {
    bars.parentElement.textContent = clusters.map((n,i) => 'Cluster ' + i + ' · ' + n).join('   /   ');
  } else {
    Chart.defaults.color = '#aab9cd';
    Chart.defaults.plugins.legend.display = false;
    Chart.defaults.maintainAspectRatio = false;
    new Chart(document.querySelector('#severity'), {
      type: 'doughnut',
      data: {labels:['High','Medium'], datasets:[{
        data: [high, medium], backgroundColor:['#ff706d','#f6c451'],
        borderWidth: 3, borderColor:'#161b22', borderRadius:4
      }]},
      options:{cutout:'76%'}
    });
    new Chart(bars, {
      type:'bar',
      data:{labels:clusters.map((_,i) => 'Cluster ' + i),datasets:[{
        data:clusters, backgroundColor:['#56d7bd','#649fff','#ac8bf7','#f6c451','#ff827d'],
        borderRadius:5, barThickness:14
      }]},
      options:{indexAxis:'y',layout:{padding:{right:56}},scales:{
        x:{beginAtZero:true,grid:{color:'#29323e'},ticks:{precision:0,maxTicksLimit:6}},
        y:{grid:{display:false},border:{display:false}}
      }},
      plugins:[{id:'counts',afterDatasetsDraw(chart){
        const ctx = chart.ctx;
        ctx.save();
        ctx.fillStyle = '#ebf1f8';
        ctx.textBaseline = 'middle';
        chart.getDatasetMeta(0).data.forEach((bar,i) => ctx.fillText(clusters[i],bar.x+8,bar.y));
        ctx.restore();
      }}]
    });
  }
}
