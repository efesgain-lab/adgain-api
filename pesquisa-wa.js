// ============================================================
// Pesquisa "o que te fez se cadastrar?" pelo WhatsApp do robô.
//
// Fora da janela de 24h a Meta só deixa enviar template aprovado, então
// a pergunta vai como template de MARKETING com duas variáveis:
//   {{1}} primeiro nome   {{2}} mês do cadastro ("novembro")
//
// Endpoints (protegidos pelo WHATSAPP_VERIFY_TOKEN):
//   GET  /api/whatsapp/pesquisa/template?token=...       -> status do template
//   GET  /api/whatsapp/pesquisa/template?token=...&do=1  -> cria p/ aprovação
//   POST /api/whatsapp/pesquisa/enviar?token=...
//        body: { limite: 50, teste: true|false, apenas: ["5565..."] }
//        A lista é montada AQUI a partir do cadastro; a resposta traz só o placar.
//   GET  /api/whatsapp/pesquisa/resultado?token=...      -> página com as respostas
//   GET  /api/whatsapp/pesquisa/audio?token=...&id=...   -> toca um áudio recebido
//
// Quem recebeu a pesquisa e responde "1".."5" NÃO cai no menu do robô
// (onde 1 = planos, 2 = anunciar...): a resposta é gravada em
// `wa_pesquisa/{telefone}` e o robô só agradece. Texto livre é gravado e
// segue para o atendimento normal; áudio é gravado para a equipe ouvir.
// Controle de duplicados: 1 doc por telefone em `wa_pesquisa`.
// ============================================================

const { FieldValue } = require('firebase-admin/firestore');
const { getDb } = require('./firebase');

const GRAPH_VERSION = 'v23.0';
const TEMPLATE = 'pesquisa_cadastro_adgain';
const TEMPLATE_LANG = 'pt_BR';
const JANELA_MS = 7 * 24 * 60 * 60 * 1000; // respostas contam como pesquisa por 7 dias
const ADMIN_UID = 'vxGkB92IYDMdF4siKVAMRYXbWeI3';

const CORPO =
  'Oi, {{1}}, tudo bem? Aqui é da AdGain.\n\n' +
  'Você se cadastrou no nosso site em {{2}} e a gente queria entender uma coisa: ' +
  'o que te fez se cadastrar na nossa plataforma?\n\n' +
  'Se for mais fácil, responde só com o número:\n' +
  '1. Tenho terra e queria anunciar\n' +
  '2. Procuro terra para comprar\n' +
  '3. Trabalho com imóvel rural (corretor, consultor)\n' +
  '4. Fiquei curioso / vi os créditos grátis\n' +
  '5. Outro motivo\n\n' +
  'E se você tem terra mas não anunciou, o que faltou? Pode ser qualquer coisa: ' +
  'não entendeu, não confiou, não quis vender agora, achou difícil. Pode responder por áudio.\n\n' +
  'Isso vai ajudar muito a gente a melhorar o site. Obrigado!';

const MOTIVOS = {
  1: 'Tenho terra e queria anunciar',
  2: 'Procuro terra para comprar',
  3: 'Trabalho com imóvel rural',
  4: 'Curioso / créditos grátis',
  5: 'Outro motivo',
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function auth(req, res) {
  if (!req.query.token || req.query.token !== process.env.WHATSAPP_VERIFY_TOKEN) {
    res.sendStatus(403);
    return false;
  }
  return true;
}

function headers() {
  return {
    Authorization: `Bearer ${process.env.WHATSAPP_TOKEN}`,
    'Content-Type': 'application/json',
  };
}

/** WhatsApp do cadastro (qualquer formato já usado), normalizado para 55DDDNÚMERO. */
function telefoneWhats(u) {
  const p = u.profile || {};
  const candidatos = [
    u.whatsapp, u.phone, u.phoneNumber,
    p.phones && p.phones.primary && p.phones.primary.number,
    p.phones && p.phones.secondary && p.phones.secondary.number,
    p.whatsapp, p.phone,
    Array.isArray(u.phoneDigits) && u.phoneDigits.length ? u.phoneDigits[0] : null,
  ];
  for (const v of candidatos) {
    let d = String(v || '').replace(/\D/g, '').replace(/^0+/, '');
    if (d.length === 10 || d.length === 11) d = '55' + d;
    if (d.startsWith('55') && (d.length === 12 || d.length === 13)) return d;
  }
  return null;
}

/** O wa_id da Meta pode vir sem o nono dígito — devolve as duas formas do número. */
function variantes(tel) {
  if (tel.length === 13 && tel[4] === '9') return [tel, tel.slice(0, 4) + tel.slice(5)];
  if (tel.length === 12) return [tel, tel.slice(0, 4) + '9' + tel.slice(4)];
  return [tel];
}

/** "MARIA SILVA" -> "Maria"; devolve '' quando não há um nome de verdade. */
function primeiroNome(nome) {
  const p = String(nome || '').trim().split(/\s+/)[0] || '';
  if (p.length < 2 || !/^[A-Za-zÀ-ÿ]+$/.test(p)) return '';
  return p.charAt(0).toUpperCase() + p.slice(1).toLowerCase();
}

function paraData(v) {
  if (!v) return null;
  if (v.toDate) return v.toDate();
  const d = new Date(v);
  return isNaN(d.getTime()) ? null : d;
}

/** Mês do cadastro por extenso; com o ano quando não é o ano corrente. */
function mesDoCadastro(v) {
  const d = paraData(v);
  if (!d) return '';
  const tz = { timeZone: 'America/Cuiaba' };
  const mes = d.toLocaleDateString('pt-BR', { ...tz, month: 'long' });
  const ano = d.toLocaleDateString('pt-BR', { ...tz, year: 'numeric' });
  const anoAtual = new Date().toLocaleDateString('pt-BR', { ...tz, year: 'numeric' });
  return ano === anoAtual ? mes : `${mes} de ${ano}`;
}

const mascarar = (tel) => tel.slice(0, 4) + '*****' + tel.slice(-4);
const esc = (s) => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const fmtTel = (t) => (t.length >= 12 ? `(${t.slice(2, 4)}) ${t.slice(4, -4)}-${t.slice(-4)}` : t);
// Brasília/Cuiabá não têm mais horário de verão; o fuso fixo evita a hora
// adiantada que tabelas antigas de fuso ainda aplicam em dezembro.
const fmtHora = (v) => {
  const d = paraData(v);
  if (!d) return '';
  const l = new Date(d.getTime() - 4 * 3600000);
  const z = (n) => String(n).padStart(2, '0');
  return `${z(l.getUTCDate())}/${z(l.getUTCMonth() + 1)}, ${z(l.getUTCHours())}:${z(l.getUTCMinutes())}`;
};

/** Doc da pesquisa deste número (aceita com ou sem o nono dígito). */
async function docDaPesquisa(db, waId) {
  const refs = variantes(String(waId)).map((t) => db.collection('wa_pesquisa').doc(t));
  const snaps = await db.getAll(...refs);
  return snaps.find((s) => s.exists && s.data().status === 'enviado') || null;
}

/**
 * Chamado pelo robô a cada mensagem recebida. Devolve true quando a mensagem
 * era resposta da pesquisa e já foi tratada (o robô não deve responder de novo).
 */
async function tratarResposta(msg, from, sendText) {
  try {
    const db = getDb();
    if (!db || !msg || !from) return false;
    if (!['text', 'audio'].includes(msg.type)) return false;
    const snap = await docDaPesquisa(db, from);
    if (!snap) return false;
    const d = snap.data();
    const enviadoEm = paraData(d.em);
    if (d.encerrada || !enviadoEm || Date.now() - enviadoEm.getTime() > JANELA_MS) return false;
    const agora = new Date();

    if (msg.type === 'audio') {
      const id = msg.audio && msg.audio.id;
      if (!id) return false;
      await snap.ref.set(
        { audios: FieldValue.arrayUnion({ id, em: agora }), respondeuEm: agora },
        { merge: true }
      );
      await sendText(from, 'Recebi seu áudio, muito obrigado! 🙏 Nossa equipe vai ouvir com atenção.');
      return true;
    }

    const texto = String((msg.text && msg.text.body) || '').trim();
    if (!texto) return false;
    const t = texto.toLowerCase();

    // pediu o menu / cumprimentou: a pesquisa sai da frente e o robô volta ao normal
    if (/^(menu|oi|ola|olá|bom dia|boa tarde|boa noite|inicio|início|start|humano|atendente)$/.test(t)) {
      await snap.ref.set({ encerrada: true }, { merge: true });
      return false;
    }

    // "1", "2.", "opção 3", "1 e 3", "1, 4"
    if (/^(?:op[cç][aã]o\s*|op[cç][oõ]es\s*|n[uú]mero\s*)?[1-5](?:\s*(?:e|,|\/|-)?\s*[1-5]){0,4}\s*[.)]?$/.test(t)) {
      const ns = [...new Set(t.match(/[1-5]/g).map(Number))];
      await snap.ref.set(
        { motivos: FieldValue.arrayUnion(...ns), respondeuEm: agora },
        { merge: true }
      );
      await sendText(
        from,
        `Anotado, obrigado! 🙏 (${ns.map((n) => `${n}. ${MOTIVOS[n]}`).join(' · ')})\n\n` +
        'Se quiser contar mais — o que faltou, o que achou difícil — pode escrever ou mandar um áudio por aqui.'
      );
      return true;
    }

    // texto livre: grava como resposta e deixa o atendimento normal responder
    await snap.ref.set(
      { textos: FieldValue.arrayUnion({ texto: texto.slice(0, 1500), em: agora }), respondeuEm: agora },
      { merge: true }
    );
    return false;
  } catch (err) {
    console.warn('[pesquisa] resposta não registrada:', err.message);
    return false;
  }
}

function registerPesquisa(app) {
  // ---------- template ----------
  app.get('/api/whatsapp/pesquisa/template', async (req, res) => {
    if (!auth(req, res)) return;
    const waba = process.env.WHATSAPP_WABA_ID || '1011685214925033';
    try {
      if (req.query.do) {
        const r = await fetch(`https://graph.facebook.com/${GRAPH_VERSION}/${waba}/message_templates`, {
          method: 'POST',
          headers: headers(),
          body: JSON.stringify({
            name: TEMPLATE,
            language: TEMPLATE_LANG,
            category: 'MARKETING',
            components: [
              { type: 'BODY', text: CORPO, example: { body_text: [['Maria', 'novembro']] } },
              { type: 'BUTTONS', buttons: [{ type: 'QUICK_REPLY', text: 'Não tenho interesse' }] },
            ],
          }),
        });
        const d = await r.json().catch(() => ({}));
        console.log('[pesquisa] criar template', r.status, JSON.stringify(d).slice(0, 300));
        return res.status(r.ok ? 200 : 502).json({ criado: r.ok, resposta: d });
      }
      const r = await fetch(
        `https://graph.facebook.com/${GRAPH_VERSION}/${waba}/message_templates?fields=name,status,category,rejected_reason&limit=100`,
        { headers: headers() }
      );
      const d = await r.json().catch(() => ({}));
      const t = (d.data || []).find((x) => x.name === TEMPLATE);
      res.json(t || { status: 'INEXISTENTE' });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  // ---------- envio ----------
  app.post('/api/whatsapp/pesquisa/enviar', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb();
    if (!db) return res.status(500).json({ error: 'Firestore indisponível' });

    const body = req.body || {};
    const limite = Math.min(Math.max(parseInt(body.limite, 10) || 50, 1), 50);
    const teste = !!body.teste;
    const apenas = Array.isArray(body.apenas) ? body.apenas.map((t) => String(t).replace(/\D/g, '')) : null;

    try {
      const [usersSnap, optSnap, enviadosSnap] = await Promise.all([
        db.collection('users').get(),
        db.collection('wa_optout').get(),
        db.collection('wa_pesquisa').get(),
      ]);
      const optout = new Set(optSnap.docs.map((d) => d.id));
      const jaEnviado = new Set(enviadosSnap.docs.filter((d) => d.data().status === 'enviado').map((d) => d.id));

      const alvo = [];
      const vistos = new Set();
      const placar = { cadastrados: 0, semTelefone: 0, semNome: 0, optout: 0, jaEnviados: 0, foraDoFiltro: 0 };
      usersSnap.forEach((doc) => {
        const u = doc.data() || {};
        const email = String(u.email || '').toLowerCase();
        if ((doc.id === ADMIN_UID && !apenas) || /@adgain-teste\.com$|@example\.com$/.test(email)) return;
        placar.cadastrados++;
        const tel = telefoneWhats(u);
        if (!tel) { placar.semTelefone++; return; }
        if (vistos.has(tel)) return;
        vistos.add(tel);
        if (apenas && !variantes(tel).some((v) => apenas.includes(v))) { placar.foraDoFiltro++; return; }
        if (variantes(tel).some((v) => optout.has(v))) { placar.optout++; return; }
        if (variantes(tel).some((v) => jaEnviado.has(v))) { placar.jaEnviados++; return; }
        const nome = primeiroNome(u.displayName || u.name || (u.profile && u.profile.fullName));
        const mes = mesDoCadastro(u.createdAt);
        if (!nome || !mes) { placar.semNome++; return; }
        alvo.push({ tel, uid: doc.id, nomeCompleto: String(u.displayName || '').trim(), cadastro: paraData(u.createdAt), params: [nome, mes] });
      });

      // sorteio (Fisher-Yates): cada lote pega, ao acaso, quem ainda não recebeu
      for (let i = alvo.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [alvo[i], alvo[j]] = [alvo[j], alvo[i]];
      }

      const resultados = { ...placar, template: TEMPLATE, teste, aEnviar: alvo.length, enviados: 0, erros: [] };
      const col = db.collection('wa_pesquisa');
      for (const dest of alvo) {
        if (resultados.enviados >= limite) break;
        if (teste) { resultados.enviados++; continue; }
        try {
          const r = await fetch(
            `https://graph.facebook.com/${GRAPH_VERSION}/${process.env.WHATSAPP_PHONE_ID}/messages`,
            {
              method: 'POST',
              headers: headers(),
              body: JSON.stringify({
                messaging_product: 'whatsapp',
                to: dest.tel,
                type: 'template',
                template: {
                  name: TEMPLATE,
                  language: { code: TEMPLATE_LANG },
                  components: [
                    { type: 'body', parameters: dest.params.map((text) => ({ type: 'text', text })) },
                  ],
                },
              }),
            }
          );
          const d = await r.json().catch(() => ({}));
          if (r.ok && d.messages && d.messages[0]) {
            await col.doc(dest.tel).set({
              status: 'enviado', messageId: d.messages[0].id, em: new Date(),
              uid: dest.uid, nome: dest.nomeCompleto, cadastro: dest.cadastro,
            });
            resultados.enviados++;
          } else {
            const erro = (d.error && (d.error.message + (d.error.error_data ? ' | ' + JSON.stringify(d.error.error_data) : ''))) || ('HTTP ' + r.status);
            await col.doc(dest.tel).set({ status: 'erro', erro, em: new Date(), uid: dest.uid }, { merge: true });
            resultados.erros.push({ tel: mascarar(dest.tel), erro });
            // erro de pagamento/limite derruba o lote inteiro — para na hora
            if (d.error && [131042, 131048, 131056, 80007].includes(d.error.code)) {
              resultados.abortado = 'erro de cobrança/limite: ' + erro;
              break;
            }
          }
        } catch (err) {
          resultados.erros.push({ tel: mascarar(dest.tel), erro: err.message });
        }
        await sleep(1100); // ~1 msg/seg — bem abaixo do teto da Meta
      }
      resultados.restantes = Math.max(alvo.length - resultados.enviados - resultados.erros.length, 0);
      console.log(
        '[pesquisa] lote%s: %d enviados, %d erros, %d restantes%s',
        teste ? ' (TESTE)' : '', resultados.enviados, resultados.erros.length, resultados.restantes,
        resultados.abortado ? ' (ABORTADO: ' + resultados.abortado + ')' : ''
      );
      res.json(resultados);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  // ---------- áudio recebido (repasse da mídia da Meta) ----------
  app.get('/api/whatsapp/pesquisa/audio', async (req, res) => {
    if (!auth(req, res)) return;
    const id = String(req.query.id || '').replace(/[^0-9A-Za-z_-]/g, '');
    if (!id) return res.status(400).send('id obrigatório');
    try {
      const meta = await (await fetch(`https://graph.facebook.com/${GRAPH_VERSION}/${id}`, { headers: headers() })).json();
      if (!meta.url) return res.status(404).send('Áudio não está mais disponível.');
      const r = await fetch(meta.url, { headers: { Authorization: `Bearer ${process.env.WHATSAPP_TOKEN}` } });
      if (!r.ok) return res.status(502).send('Não consegui baixar o áudio.');
      res.set('Content-Type', (meta.mime_type || 'audio/ogg').split(';')[0]);
      res.send(Buffer.from(await r.arrayBuffer()));
    } catch (err) {
      res.status(500).send(err.message);
    }
  });

  // ---------- página de resultado ----------
  app.get('/api/whatsapp/pesquisa/resultado', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb();
    if (!db) return res.status(500).send('Firestore indisponível');
    try {
      const snap = await db.collection('wa_pesquisa').get();
      const docs = snap.docs.map((d) => ({ tel: d.id, ...d.data() }));
      const enviados = docs.filter((d) => d.status === 'enviado');
      const erros = docs.filter((d) => d.status === 'erro');
      const responderam = enviados
        .filter((d) => d.respondeuEm)
        .sort((a, b) => (paraData(b.respondeuEm) || 0) - (paraData(a.respondeuEm) || 0));
      const porMotivo = {};
      responderam.forEach((d) => (d.motivos || []).forEach((n) => { porMotivo[n] = (porMotivo[n] || 0) + 1; }));
      const tok = encodeURIComponent(req.query.token);
      const linhas = responderam.map((d) => {
        const motivos = (d.motivos || []).map((n) => `<b>${n}. ${esc(MOTIVOS[n])}</b>`).join(' · ');
        const textos = (d.textos || []).map((x) => `<div class="txt">“${esc(x.texto)}”</div>`).join('');
        const audios = (d.audios || []).map((x) =>
          `<audio controls preload="none" src="/api/whatsapp/pesquisa/audio?token=${tok}&id=${esc(x.id)}"></audio>`).join('');
        return `<div class="card"><div class="quem">${esc(d.nome || 'Sem nome')} · ` +
          `<a href="/api/whatsapp/conversas?token=${tok}&tel=${esc(d.tel)}">${fmtTel(d.tel)}</a>` +
          `<i>${fmtHora(d.respondeuEm)}</i></div>${motivos ? `<div>${motivos}</div>` : ''}${textos}${audios}</div>`;
      }).join('');
      res.send(`<!DOCTYPE html><html lang="pt-BR"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="refresh" content="120">
<title>Pesquisa de cadastro · AdGain</title><style>
body{font-family:'Segoe UI',system-ui,sans-serif;background:#f4f6f1;color:#2b2a27;margin:0;padding:16px;max-width:820px}
h1{font-size:19px;color:#215c25;margin:0 0 10px}h2{font-size:15px;margin:18px 0 8px}
.placar{display:flex;gap:10px;flex-wrap:wrap}.placar div{background:#fff;border-radius:10px;padding:10px 14px;font-size:13px}
.placar b{display:block;font-size:22px;color:#215c25}
table{border-collapse:collapse;background:#fff;border-radius:10px;font-size:14px}td{padding:6px 14px;border-bottom:1px solid #eef0ea}
.card{background:#fff;border-radius:10px;padding:10px 12px;margin-bottom:8px;font-size:14px}
.quem{color:#555;font-size:13px;margin-bottom:4px}.quem i{float:right;font-style:normal;color:#8a9184}
.txt{margin-top:5px;white-space:pre-wrap}audio{display:block;margin-top:6px;width:100%}a{color:#215c25}
</style></head><body>
<h1>📋 Pesquisa: o que te fez se cadastrar?</h1>
<div class="placar"><div><b>${enviados.length}</b>receberam</div><div><b>${responderam.length}</b>responderam</div>
<div><b>${erros.length}</b>não entregues</div></div>
<h2>Motivo do cadastro</h2>
<table>${[1, 2, 3, 4, 5].map((n) => `<tr><td>${n}. ${esc(MOTIVOS[n])}</td><td><b>${porMotivo[n] || 0}</b></td></tr>`).join('')}</table>
<h2>Respostas (${responderam.length})</h2>
${linhas || '<p>Ninguém respondeu ainda.</p>'}
</body></html>`);
    } catch (err) {
      res.status(500).send(err.message);
    }
  });
}

module.exports = registerPesquisa;
module.exports.tratarResposta = tratarResposta;
module.exports._interno = { telefoneWhats, variantes, primeiroNome, mesDoCadastro, CORPO, TEMPLATE };
