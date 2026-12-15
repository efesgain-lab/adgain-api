// ============================================================
// Convite de integração para empresas de CRM, pelo WhatsApp do robô.
// (Pedido do Nilton, 15/12/2026: "manda pelo nosso bot".)
//
// A Meta só deixa a empresa iniciar conversa com template aprovado.
//   GET  /api/whatsapp/crm/template?token=...        -> situação do template
//   GET  /api/whatsapp/crm/template?token=...&do=1   -> envia para aprovação
//   POST /api/whatsapp/crm/enviar?token=...          { para: "55...", empresa: "ImobiBrasil" }
//   GET  /api/whatsapp/crm/resultado?token=...       -> quem recebeu e o que respondeu
//
// Quem recebeu o convite é EMPRESA, e costuma ter atendimento automático: se o
// nosso robô respondesse, os dois ficariam conversando sozinhos. Por isso, por
// 60 dias o robô fica calado com esses números: grava a resposta em
// `wa_crm/{telefone}` e repassa ao Nilton. O botão "Não tenho interesse" segue
// o fluxo normal (opt-out).
// ============================================================

const { FieldValue } = require('firebase-admin/firestore');
const { getDb } = require('./firebase');

const GRAPH_VERSION = 'v23.0';
const TEMPLATE = 'integracao_crm_adgain';
const TEMPLATE_LANG = 'pt_BR';
const SILENCIO_MS = 60 * 24 * 60 * 60 * 1000;
const MAX_REPASSES = 5; // atendimento automático manda várias mensagens seguidas

const CORPO =
  'Olá, equipe {{1}}, tudo bem? Aqui é da AdGain, portal de imóveis rurais e terrenos.\n\n' +
  'Em setembro falamos com vocês sobre incluir a AdGain na lista de portais. De lá para cá a Jetimob já integrou: ' +
  '7 imobiliárias clientes dela enviam a carteira para nós, mais de 3.700 imóveis lidos todos os dias.\n\n' +
  'Lemos o mesmo arquivo XML do ZAP/VivaReal. É gratuito e sem limite de anúncios.\n\n' +
  'Com quem podemos falar para avançar? Pode responder por aqui ou em contato@adgain.com.br. Obrigado!';

const headers = () => ({
  Authorization: `Bearer ${process.env.WHATSAPP_TOKEN}`,
  'Content-Type': 'application/json',
});

function auth(req, res) {
  if (!req.query.token || req.query.token !== process.env.WHATSAPP_VERIFY_TOKEN) {
    res.sendStatus(403);
    return false;
  }
  return true;
}

/** Mesmo celular com e sem o nono dígito (o wa_id pode vir dos dois jeitos). */
function variantes(tel) {
  const d = String(tel || '').replace(/\D/g, '');
  const v = new Set([d]);
  if (/^55\d{2}9\d{8}$/.test(d)) v.add(d.slice(0, 4) + d.slice(5));
  if (/^55\d{2}[6-9]\d{7}$/.test(d)) v.add(d.slice(0, 4) + '9' + d.slice(4));
  return [...v];
}

async function acha(db, colecao, tel) {
  const snaps = await db.getAll(...variantes(tel).map((t) => db.collection(colecao).doc(t)));
  return snaps.find((s) => s.exists) || null;
}

/**
 * Chamado pelo robô a cada mensagem recebida. Devolve true quando quem escreveu
 * é uma empresa convidada: a resposta foi gravada e o robô não deve responder.
 */
async function tratarResposta(msg, from, sendText, adminTel) {
  try {
    const db = getDb();
    if (!db || !msg || !from || msg.type === 'button') return false;
    const snap = await acha(db, 'wa_crm', from);
    if (!snap) return false;
    const d = snap.data();
    const em = d.em && d.em.toDate ? d.em.toDate() : new Date(d.em);
    if (d.status !== 'enviado' || Date.now() - em.getTime() > SILENCIO_MS) return false;
    const texto = String((msg.text && msg.text.body) || `[${msg.type}]`).slice(0, 1500);
    const repassar = (d.repasses || 0) < MAX_REPASSES;
    await snap.ref.set({
      respostas: FieldValue.arrayUnion({ texto, em: new Date() }),
      respondeuEm: new Date(),
      ...(repassar ? { repasses: FieldValue.increment(1) } : {}),
    }, { merge: true });
    if (repassar && adminTel) {
      await Promise.resolve(sendText(adminTel, `💼 *${d.empresa}* respondeu ao convite de integração:\n\n${texto}\n\nwa.me/${from}`))
        .catch((e) => console.warn('[crm-wa] repasse não entregue:', e.message));
    }
    return true;
  } catch (err) {
    console.warn('[crm-wa] resposta não registrada:', err.message);
    return false;
  }
}

function registerCrm(app) {
  app.get('/api/whatsapp/crm/template', async (req, res) => {
    if (!auth(req, res)) return;
    const waba = process.env.WHATSAPP_WABA_ID || '1011685214925033';
    const url = `https://graph.facebook.com/${GRAPH_VERSION}/${waba}/message_templates`;
    try {
      if (req.query.do) {
        const r = await fetch(url, {
          method: 'POST',
          headers: headers(),
          body: JSON.stringify({
            name: TEMPLATE, language: TEMPLATE_LANG, category: 'MARKETING',
            components: [
              { type: 'BODY', text: CORPO, example: { body_text: [['ImobiBrasil']] } },
              { type: 'BUTTONS', buttons: [{ type: 'QUICK_REPLY', text: 'Não tenho interesse' }] },
            ],
          }),
        });
        const d = await r.json().catch(() => ({}));
        return res.status(r.ok ? 200 : 502).json({ criado: r.ok, resposta: d });
      }
      const r = await fetch(`${url}?fields=name,status,category,rejected_reason&limit=100`, { headers: headers() });
      const d = await r.json().catch(() => ({}));
      res.json((d.data || []).find((x) => x.name === TEMPLATE) || { status: 'INEXISTENTE' });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.post('/api/whatsapp/crm/enviar', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb();
    if (!db) return res.status(500).json({ error: 'Firestore indisponível' });
    const para = String((req.body || {}).para || '').replace(/\D/g, '');
    const empresa = String((req.body || {}).empresa || '').trim().slice(0, 40);
    if (!/^55\d{10,11}$/.test(para) || !empresa) return res.status(400).json({ error: 'para (55DDDnúmero) e empresa são obrigatórios' });
    try {
      if (await acha(db, 'wa_optout', para)) return res.json({ pulado: 'opt-out' });
      const antes = await acha(db, 'wa_crm', para);
      if (antes && antes.data().status === 'enviado') return res.json({ pulado: 'já enviado' });
      const r = await fetch(`https://graph.facebook.com/${GRAPH_VERSION}/${process.env.WHATSAPP_PHONE_ID}/messages`, {
        method: 'POST',
        headers: headers(),
        body: JSON.stringify({
          messaging_product: 'whatsapp', to: para, type: 'template',
          template: {
            name: TEMPLATE, language: { code: TEMPLATE_LANG },
            components: [{ type: 'body', parameters: [{ type: 'text', text: empresa }] }],
          },
        }),
      });
      const d = await r.json().catch(() => ({}));
      const ok = r.ok && d.messages && d.messages[0];
      const erro = ok ? null : ((d.error && d.error.message) || 'HTTP ' + r.status);
      await db.collection('wa_crm').doc(para).set({
        empresa, status: ok ? 'enviado' : 'erro', erro, messageId: ok ? d.messages[0].id : null, em: new Date(),
      }, { merge: true });
      res.status(ok ? 200 : 502).json({ enviado: !!ok, empresa, erro });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get('/api/whatsapp/crm/resultado', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb();
    if (!db) return res.status(500).json({ error: 'Firestore indisponível' });
    const snap = await db.collection('wa_crm').get();
    const iso = (v) => (v && v.toDate ? v.toDate().toISOString() : v || null);
    res.json(snap.docs.map((x) => {
      const d = x.data();
      return { telefone: x.id, empresa: d.empresa, status: d.status, erro: d.erro || null, em: iso(d.em),
        respostas: (d.respostas || []).map((y) => ({ texto: y.texto, em: iso(y.em) })) };
    }));
  });
}

module.exports = registerCrm;
module.exports.tratarResposta = tratarResposta;
module.exports.interno = { CORPO, variantes };
