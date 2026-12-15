// ============================================================
// Entrada automática de carteiras de PARCEIROS (Jetimob e outros CRMs
// que geram um arquivo VivaReal/ZAP por imobiliária).
//
// Decisão do Nilton (14/12/2026): a imobiliária que ativa a AdGain no
// CRM "já pediu para anunciar" — então a AdGain cria a conta dela,
// publica os imóveis e manda o e-mail de boas-vindas pedindo para
// completar o cadastro. Antes, o arquivo chegava por e-mail e nada
// acontecia (era preciso a imobiliária criar conta e colar o link).
//
// Como funciona:
//  • parceiros_feed/{id} guarda cada arquivo cadastrado (id = md5 da URL).
//  • Cadastrar: cria a conta (se o e-mail ainda não tem), sem disparar o
//    e-mail padrão de bônus, e roda a 1ª sincronização em segundo plano.
//  • Sincronizar (1x por dia, sozinho): imóvel novo entra publicado pela
//    localização (coordenada do arquivo ou endereço), o que mudou é
//    atualizado, o que saiu do arquivo é tirado do ar.
//  • Ao terminar a 1ª sincronização com anúncios no ar, marca
//    boasVindas.solicitadoEm — a Cloud Function onParceiroFeedEscrito
//    (que tem o SMTP) envia o e-mail e grava boasVindas.enviadoEm.
//
// Rotas (todas com ?token=<WHATSAPP_VERIFY_TOKEN>):
//   POST /api/parceiros/feed         { feedUrl, origem?, cnpj?, creci?, telefone?, email?, nome?, enviarBoasVindas? }
//   POST /api/parceiros/sincronizar  { id }            (roda agora, em segundo plano)
//   POST /api/parceiros/pausar       { id, pausar }    (pausa/retoma; pausar tira os anúncios do ar)
//   GET  /api/parceiros                                (situação de todos, JSON)
// ============================================================

const crypto = require('crypto');
const { XMLParser } = require('fast-xml-parser');
const { getAuth } = require('firebase-admin/auth');
const { getDb } = require('./firebase');
const { helpers } = require('./import-xml');
const { arr, s, num, mapListing, geocodificar, entraNoPortal, urlDeFeedValida, MAX_FEED_BYTES } = helpers;

const COLECAO = 'parceiros_feed';
const INTERVALO_SYNC_MS = 20 * 60 * 60 * 1000; // 1x por dia (folga de 4h)
const VALIDADE_BONUS_DIAS_PADRAO = 20;         // igual a backend/functions/src/services/bonus-expiracao.ts
const emAndamento = new Set();

const semAcento = (t) => String(t || '').toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '');
const soDigitos = (t) => String(t || '').replace(/\D/g, '');
const idDoFeed = (url) => crypto.createHash('md5').update(String(url).trim()).digest('hex').slice(0, 16);

function auth(req, res) {
  if (!req.query.token || req.query.token !== process.env.WHATSAPP_VERIFY_TOKEN) { res.sendStatus(403); return false; }
  return true;
}

function distanciaKm(a, b) {
  const R = (x) => (x * Math.PI) / 180;
  const dLat = R(b.lat - a.lat), dLng = R(b.lng - a.lng);
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(R(a.lat)) * Math.cos(R(b.lat)) * Math.sin(dLng / 2) ** 2;
  return 6371 * 2 * Math.atan2(Math.sqrt(h), Math.sqrt(1 - h));
}

/** Tipo AdGain pela 1ª palavra do título (mesma regra do app: xml-import.service.ts → classificarTipo). */
function tipoPeloTitulo(titulo, padrao) {
  const m = semAcento(titulo).replace(/^[^a-z0-9]+/, '')
    .match(/^(fazenda|sitio|chacara|haras|rancho|gleba|estancia|granja|area|terreno|lote|propriedade rural|imovel rural)\b/);
  if (!m) return padrao;
  const p = m[1];
  return p === 'fazenda' || p === 'estancia' || p === 'gleba' || p.includes('rural') ? 'fazenda'
    : p === 'sitio' || p === 'granja' || p === 'rancho' ? 'sitio'
    : p === 'chacara' ? 'chacara'
    : p === 'haras' ? 'haras'
    : 'terreno';
}

async function baixarFeed(url) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 240000); // a Jetimob às vezes leva mais de 1 min num arquivo de 8 MB
  try {
    const r = await fetch(String(url), { redirect: 'follow', signal: ctrl.signal, headers: { 'user-agent': 'AdGain-FeedImporter/1.0 (contato@adgain.com.br)' } });
    if (!r.ok) throw new Error(`o arquivo respondeu HTTP ${r.status}`);
    const buf = Buffer.from(await r.arrayBuffer());
    if (buf.length > MAX_FEED_BYTES) throw new Error('arquivo maior que 20 MB');
    const raiz = new XMLParser({ ignoreAttributes: false, attributeNamePrefix: '@_', trimValues: true }).parse(buf.toString('utf8'));
    const listings = arr(raiz?.ListingDataFeed?.Listings?.Listing ?? raiz?.listingDataFeed?.listings?.listing ?? raiz?.Listings?.Listing);
    const cab = raiz?.ListingDataFeed?.Header || {};
    return { listings, provedor: s(cab.Provider), nomeCabecalho: s(cab.ContactName) };
  } finally { clearTimeout(timer); }
}

/** Dados da imobiliária que vêm DENTRO do arquivo (ContactInfo do 1º imóvel que tiver). */
function contatoDoFeed(listings, nomeCabecalho) {
  const out = { nome: nomeCabecalho || '', email: '', telefone: '', site: '' };
  for (const l of listings) {
    const c = l?.ContactInfo; if (!c) continue;
    out.nome = out.nome || s(c.Name) || s(c.OfficeName);
    out.email = out.email || s(c.Email).toLowerCase();
    // Telefone de enfeite (99999-9999, 0000-0000…) não vale: o botão de WhatsApp abriria num número que não existe
    const tel = soDigitos(c.Telephone);
    out.telefone = out.telefone || (tel.length >= 10 && !/(\d)\1{6,}/.test(tel) ? tel : '');
    out.site = out.site || s(c.Website);
    if (out.nome && out.email && out.telefone) break;
  }
  return out;
}

/**
 * Conta da imobiliária. Se o e-mail já tem conta, usa a existente (e não mexe
 * no perfil). Senão cria perfil + carteira ANTES da conta: o gatilho
 * onUserCreated só manda o e-mail padrão de bônus quando é ele que cria a
 * carteira — aqui quem avisa é o e-mail de boas-vindas do parceiro.
 */
async function garantirConta(db, p) {
  const autent = getAuth();
  try {
    const u = await autent.getUserByEmail(p.email);
    return { uid: u.uid, criada: false };
  } catch (e) {
    if (e?.code !== 'auth/user-not-found') throw e;
  }
  const uid = db.collection('users').doc().id;
  const agora = new Date();
  const cfg = (await db.collection('credit_config').doc('global').get()).data() || {};
  const bonus = Math.max(0, Math.floor(Number(cfg.welcomeBonus ?? 5)) || 0);
  let dias = Math.floor(Number(cfg.welcomeBonusValidityDays));
  if (!(Number.isFinite(dias) && dias >= 1 && dias <= 365)) dias = VALIDADE_BONUS_DIAS_PADRAO;
  const fim = new Date(agora.getTime() + dias * 86400000);
  const bonusExpiresAt = new Date(Date.UTC(fim.getUTCFullYear(), fim.getUTCMonth(), fim.getUTCDate(), 23 + 4, 59, 59)); // 23:59:59 em Cuiabá

  const fone = soDigitos(p.telefone).replace(/^55(?=\d{10,11}$)/, '');
  const lote = db.batch();
  lote.set(db.collection('users').doc(uid), {
    uid, email: p.email, displayName: p.nome, emailVerified: false,
    documentType: 'cnpj',
    ...(soDigitos(p.cnpj).length === 14 ? { cnpj: soDigitos(p.cnpj) } : {}),
    ...(p.creci ? { creci: String(p.creci) } : {}),
    ...(fone.length >= 10 ? { profile: { phone: `55${fone}`, phones: { primary: { code: '55', number: fone } } }, phoneDigits: [fone, `55${fone}`] } : {}),
    interesse: 'anunciar',
    origem: { utm_source: p.origem || 'parceiro', utm_medium: 'integracao' },
    // Conta nascida da integração: o app/admin sabem que o cadastro ainda precisa ser completado pela imobiliária
    parceiro: { origem: p.origem || 'parceiro', feedId: p.id, site: p.site || null, contaCriadaAutomaticamente: true, cadastroCompleto: false },
    createdAt: agora, updatedAt: agora,
  });
  lote.set(db.collection('user_credits').doc(uid), {
    userId: uid, balance: bonus,
    balanceBreakdown: { franchiseBalance: 0, bonusBalance: bonus, purchasedBalance: 0, rewardBalance: 0 },
    ...(bonus > 0 ? { bonusExpiresAt } : {}),
    withdrawableBalance: 0, totalEarned: 0, totalWithdrawn: 0,
    lastFranchiseReset: agora, createdAt: agora, updatedAt: agora,
  });
  if (bonus > 0) {
    lote.set(db.collection('credit_transactions').doc(), {
      userId: uid, amount: bonus, type: 'bonus', description: 'Créditos de boas-vindas', balanceAfter: bonus, createdAt: agora,
    });
  }
  await lote.commit();
  // Senha aleatória (ninguém a conhece): a imobiliária cria a dela por "Esqueci minha senha".
  // Sem o provedor de senha, a recuperação de senha do site recusa a conta.
  await autent.createUser({ uid, email: p.email, displayName: p.nome, emailVerified: false, password: crypto.randomBytes(30).toString('base64') + 'aA1!' });
  return { uid, criada: true };
}

async function localizar(doc, loc) {
  const cidade = doc.location.city, uf = doc.location.state;
  if (!cidade) return null;
  const centro = await geocodificar({ cidade, uf });
  const c = doc.location.coordinates;
  if (c && Math.abs(c.lat) <= 90 && Math.abs(c.lng) <= 180) {
    // CRMs às vezes mandam um ponto genérico (lotes de Sorocaba com coordenada de Campinas): aí vale o endereço
    if (!centro || distanciaKm(c, centro) <= 60) return { lat: c.lat, lng: c.lng, precisao: 'coordenada' };
  }
  const p = await geocodificar({ cep: s(loc.PostalCode), rua: s(loc.Address), numero: s(loc.StreetNumber), bairro: s(loc.Neighborhood), cidade, uf });
  return p || centro || null;
}

async function sincronizar(db, id) {
  if (emAndamento.has(id)) return { jaRodando: true };
  emAndamento.add(id);
  const ref = db.collection(COLECAO).doc(id);
  const res = { noArquivo: 0, entram: 0, novos: 0, atualizados: 0, publicados: 0, semLocalizacao: 0, tiradosDoAr: 0, erros: [] };
  try {
    const p = (await ref.get()).data();
    if (!p || !p.uid) throw new Error('parceiro sem conta');
    if (p.status === 'pausado') return { pausado: true };
    const { listings } = await baixarFeed(p.feedUrl);
    res.noArquivo = listings.length;
    const agora = new Date();
    // Telefone: o do cadastro do parceiro; se não veio, o que a imobiliária informar depois no perfil dela
    let foneBruto = p.telefone;
    if (soDigitos(foneBruto).length < 10) {
      const u = (await db.collection('users').doc(p.uid).get()).data() || {};
      foneBruto = (Array.isArray(u.phoneDigits) ? u.phoneDigits[0] : u.phoneDigits) || u.phone || u.profile?.phone || '';
    }
    const fone = soDigitos(foneBruto).replace(/^55(?=\d{10,11}$)/, '');
    const semWhatsApp = fone.length < 10; // o app esconde o botão de WhatsApp do anúncio (sobra o chat)
    const contato = { ownerId: p.uid, ownerName: p.nome || null, ownerEmail: p.email || null, contactName: p.nome || null, contactEmail: p.email || null,
      ...(fone.length >= 10 ? { whatsAppNumber: fone, contactPhone: fone } : {}), ...(p.site ? { socialWebsite: p.site } : {}) };
    const vistos = new Set();
    let exemplo = p.exemploAnuncioId || null;

    for (const listing of listings) {
      if (!s(listing?.ListingID ?? listing?.ListingId)) continue;
      if (!entraNoPortal(listing, 'listingdatafeed')) continue;
      res.entram++;
      try {
        const { docId, doc } = mapListing(listing, p.uid, p.feedUrl);
        const loc = listing.Location || {};
        vistos.add(docId);
        doc.type = tipoPeloTitulo(doc.title, doc.type);
        if (doc.totalArea > 0 && doc.totalArea < 1) { doc.totalArea = Math.round(doc.totalArea * 10000); doc.totalAreaUnit = 'm2'; } // lote aparece em m²
        if (s(loc.Neighborhood)) doc.location.neighborhood = s(loc.Neighborhood);
        doc.integration.parceiro = p.origem || 'parceiro';
        doc.integration.vistoNoFeedEm = agora;

        const pRef = db.collection('properties').doc(docId);
        const atual = await pRef.get();
        const dados = atual.exists ? atual.data() : null;
        const st = String(dados?.status || '').toLowerCase();
        const noAr = st === 'available';
        const tiradoPorNos = !!dados?.integration?.removidoDoFeedEm || !!dados?.integration?.pausadoPeloParceiroEm;

        if (dados && noAr) {
          // No ar: atualiza só o conteúdo. Localização/parcela que o dono ajustou nunca é sobrescrita.
          await pRef.set({
            title: doc.title, description: doc.description, type: doc.type, price: doc.price,
            totalArea: doc.totalArea, totalAreaUnit: doc.totalAreaUnit, identification: doc.identification, media: doc.media,
            integration: { vistoNoFeedEm: agora, detailUrl: doc.integration.detailUrl, semWhatsApp }, updatedAt: agora,
          }, { merge: true });
          if (!semWhatsApp) await pRef.collection('private').doc('contact').set({ ...contato, updatedAtTs: agora }, { merge: true });
          res.atualizados++;
          exemplo = exemplo || docId;
          continue;
        }
        // Fora do ar por decisão do dono/admin (pausado, vendido…): respeita.
        if (dados && st !== 'draft' && !tiradoPorNos) continue;

        const ponto = await localizar(doc, loc);
        if (!ponto) {
          await pRef.set({ ...doc, ...(dados ? {} : { createdAt: agora }) }, { merge: true });
          res.semLocalizacao++;
          continue;
        }
        await pRef.set({
          ...doc,
          ...(dados ? {} : { createdAt: agora }),
          isActive: true, status: 'available', listing: { listingStatus: 'active', status: 'active' },
          publishedAt: dados?.publishedAt || agora,
          location: { ...doc.location, coordinates: { lat: ponto.lat, lng: ponto.lng }, approximate: ponto.precisao !== 'coordenada' },
          integration: { ...doc.integration, pendencia: null, vinculadoEm: agora, vinculoAutomatico: true, vinculoOrigem: 'ponto',
            semPoligono: true, precisaoLocalizacao: ponto.precisao, semWhatsApp, removidoDoFeedEm: null, pausadoPeloParceiroEm: null },
        }, { merge: true });
        await pRef.collection('private').doc('contact').set({ ...contato, updatedAtTs: agora }, { merge: true });
        if (dados) res.atualizados++; else res.novos++;
        res.publicados++;
        exemplo = exemplo || docId;
      } catch (e) {
        if (res.erros.length < 10) res.erros.push(String(e.message || e).slice(0, 140));
      }
    }

    // O que saiu do arquivo (vendido/retirado no CRM) ou deixou de entrar na regra do portal sai do ar.
    // Só com arquivo saudável: um arquivo vazio não pode derrubar a carteira. (Era `entram > 0`; mudou
    // para o arquivo ter imóveis, senão a carteira que só tinha lotes pequenos nunca sairia do ar.)
    if (res.noArquivo > 0) {
      const meus = await db.collection('properties').where('ownerId', '==', p.uid).get();
      for (const d of meus.docs) {
        const x = d.data();
        if (x.integration?.source !== 'xml-import' || x.integration?.feedUrl !== p.feedUrl) continue;
        if (vistos.has(d.id) || String(x.status).toLowerCase() !== 'available') continue;
        await d.ref.set({ isActive: false, status: 'inactive', listing: { listingStatus: 'inactive', status: 'inactive' },
          integration: { removidoDoFeedEm: agora }, updatedAt: agora }, { merge: true });
        res.tiradosDoAr++;
      }
    }

    const noArAgora = res.publicados + res.atualizados;
    const pedirBoasVindas = noArAgora > 0 && p.enviarBoasVindas !== false && !p.boasVindas?.solicitadoEm;
    await ref.set({
      ultimaSincronizacao: agora, ultimoResultado: res, ultimoErro: null, anunciosNoAr: noArAgora,
      ...(exemplo ? { exemploAnuncioId: exemplo } : {}),
      ...(pedirBoasVindas ? { boasVindas: { solicitadoEm: agora } } : {}),
    }, { merge: true });
    console.log('[parceiros-feed] sincronizado', id, JSON.stringify(res).slice(0, 300));
    return res;
  } catch (e) {
    console.error('[parceiros-feed] falha em', id, e?.message || e);
    await ref.set({ ultimaTentativa: new Date(), ultimoErro: String(e?.message || e).slice(0, 300) }, { merge: true }).catch(() => {});
    return { erro: String(e?.message || e) };
  } finally {
    emAndamento.delete(id);
  }
}

async function sincronizarVencidos() {
  const db = getDb(); if (!db) return;
  try {
    const todos = await db.collection(COLECAO).get();
    for (const d of todos.docs) {
      const p = d.data();
      if (p.status === 'pausado' || !p.uid) continue;
      const ult = p.ultimaSincronizacao?.toDate?.() || p.ultimaTentativa?.toDate?.() || null;
      if (ult && Date.now() - ult.getTime() < INTERVALO_SYNC_MS) continue;
      await sincronizar(db, d.id);
    }
  } catch (e) { console.error('[parceiros-feed] rotina diária:', e?.message || e); }
}

module.exports = function registerParceirosFeed(app) {
  app.post('/api/parceiros/feed', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb(); if (!db) return res.status(500).json({ error: 'Firestore indisponível' });
    const b = req.body || {};
    const feedUrl = String(b.feedUrl || '').trim();
    if (!urlDeFeedValida(feedUrl)) return res.status(400).json({ error: 'feedUrl inválida' });
    try {
      const id = idDoFeed(feedUrl);
      const ref = db.collection(COLECAO).doc(id);
      const existente = (await ref.get()).data();
      const { listings, provedor, nomeCabecalho } = await baixarFeed(feedUrl);
      const entram = listings.filter((l) => entraNoPortal(l, 'listingdatafeed')).length;
      const doFeed = contatoDoFeed(listings, nomeCabecalho);
      const p = {
        id, feedUrl,
        origem: String(b.origem || (/jetimob/i.test(provedor + feedUrl) ? 'jetimob' : 'parceiro')),
        nome: String(b.nome || existente?.nome || doFeed.nome || '').trim(),
        email: String(b.email || existente?.email || doFeed.email || '').trim().toLowerCase(),
        telefone: soDigitos(b.telefone || existente?.telefone || doFeed.telefone),
        site: String(b.site || existente?.site || doFeed.site || '').trim(),
        cnpj: soDigitos(b.cnpj || existente?.cnpj), creci: String(b.creci || existente?.creci || '').trim(),
      };
      if (!p.nome || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(p.email)) return res.status(422).json({ error: 'o arquivo não traz nome e e-mail da imobiliária — informe nome e email', noArquivo: listings.length, entram });
      // Só olhar (não cria nada): útil para conferir um arquivo antes de cadastrar
      if (b.apenasConferir) return res.json({ conferido: true, ...p, noArquivo: listings.length, entram, jaCadastrado: !!existente });
      if (!entram) return res.status(422).json({ error: 'nenhum imóvel deste arquivo entra na AdGain (só rurais, áreas de 1 ha ou mais e terrenos comerciais/industriais)', nome: p.nome, noArquivo: listings.length, entram: 0 });

      const conta = existente?.uid ? { uid: existente.uid, criada: !!existente.contaCriadaPorNos } : await garantirConta(db, p);
      await ref.set({
        ...p, uid: conta.uid, contaCriadaPorNos: conta.criada,
        status: existente?.status || 'ativo',
        enviarBoasVindas: b.enviarBoasVindas === false ? false : (existente?.enviarBoasVindas ?? true),
        ...(existente ? {} : { criadoEm: new Date() }),
      }, { merge: true });
      sincronizar(db, id).catch(() => {}); // segundo plano: pode levar minutos (busca de endereço é 1 por segundo)
      res.json({ id, nome: p.nome, uid: conta.uid, contaCriada: conta.criada && !existente, noArquivo: listings.length, entram, sincronizando: true });
    } catch (e) {
      console.error('[parceiros-feed] cadastro falhou:', e?.message || e);
      res.status(502).json({ error: String(e?.message || e).slice(0, 200) });
    }
  });

  app.post('/api/parceiros/sincronizar', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb(); if (!db) return res.status(500).json({ error: 'Firestore indisponível' });
    const id = String(req.body?.id || '');
    if (!id || !(await db.collection(COLECAO).doc(id).get()).exists) return res.status(404).json({ error: 'parceiro não encontrado' });
    sincronizar(db, id).catch(() => {});
    res.json({ id, sincronizando: true });
  });

  app.post('/api/parceiros/pausar', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb(); if (!db) return res.status(500).json({ error: 'Firestore indisponível' });
    const id = String(req.body?.id || ''), pausar = req.body?.pausar !== false;
    const ref = db.collection(COLECAO).doc(id);
    const p = (await ref.get()).data();
    if (!p) return res.status(404).json({ error: 'parceiro não encontrado' });
    const agora = new Date();
    let mexidos = 0;
    if (pausar) {
      const meus = await db.collection('properties').where('ownerId', '==', p.uid).get();
      for (const d of meus.docs) {
        const x = d.data();
        if (x.integration?.source !== 'xml-import' || x.integration?.feedUrl !== p.feedUrl || String(x.status).toLowerCase() !== 'available') continue;
        await d.ref.set({ isActive: false, status: 'inactive', listing: { listingStatus: 'inactive', status: 'inactive' },
          integration: { pausadoPeloParceiroEm: agora }, updatedAt: agora }, { merge: true });
        mexidos++;
      }
    }
    await ref.set({ status: pausar ? 'pausado' : 'ativo', ...(pausar ? { anunciosNoAr: 0 } : {}) }, { merge: true });
    if (!pausar) sincronizar(db, id).catch(() => {});
    res.json({ id, status: pausar ? 'pausado' : 'ativo', anunciosTiradosDoAr: mexidos });
  });

  app.get('/api/parceiros', async (req, res) => {
    if (!auth(req, res)) return;
    const db = getDb(); if (!db) return res.status(500).json({ error: 'Firestore indisponível' });
    const todos = await db.collection(COLECAO).get();
    const data = (t) => t?.toDate?.()?.toISOString?.() || null;
    res.json(todos.docs.map((d) => { const p = d.data(); return {
      id: d.id, nome: p.nome, origem: p.origem, status: p.status, email: p.email, temTelefone: soDigitos(p.telefone).length >= 10,
      uid: p.uid, contaCriadaPorNos: !!p.contaCriadaPorNos, anunciosNoAr: p.anunciosNoAr ?? null, exemploAnuncioId: p.exemploAnuncioId || null,
      ultimaSincronizacao: data(p.ultimaSincronizacao), ultimoResultado: p.ultimoResultado || null, ultimoErro: p.ultimoErro || null,
      sincronizandoAgora: emAndamento.has(d.id),
      boasVindas: { solicitadoEm: data(p.boasVindas?.solicitadoEm), enviadoEm: data(p.boasVindas?.enviadoEm), falha: p.boasVindas?.falha || null },
    }; }));
  });

  // Rotina diária: confere de hora em hora quem está há mais de 20h sem sincronizar
  setTimeout(sincronizarVencidos, 3 * 60 * 1000);
  setInterval(sincronizarVencidos, 60 * 60 * 1000);
  console.log('[parceiros-feed] Rotas /api/parceiros registradas');
};

module.exports.interno = { sincronizar, garantirConta, contatoDoFeed, baixarFeed, tipoPeloTitulo, idDoFeed };
