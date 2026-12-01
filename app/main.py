import os
import json
from datetime import datetime, timezone
from enum import Enum
from typing import Optional, List
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from motor.motor_asyncio import AsyncIOMotorClient
from bson import ObjectId
import redis.asyncio as redis

# --- Configurações de Ambiente ---
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("DB_NAME", "helpdesk_db")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# --- Enums e Pesos de Prioridade ---
class PrioridadeEnum(str, Enum):
    BAIXA = "baixa"
    MEDIA = "media"
    ALTA = "alta"
    CRITICA = "critica"

PRIORIDADE_PESO = {
    PrioridadeEnum.BAIXA: 1,
    PrioridadeEnum.MEDIA: 2,
    PrioridadeEnum.ALTA: 3,
    PrioridadeEnum.CRITICA: 4,
}

class SituacaoEnum(str, Enum):
    ABERTO = "aberto"
    EM_ANDAMENTO = "em_andamento"
    AGUARDANDO_USUARIO = "aguardando_usuario"
    RESOLVIDO = "resolvido"
    FECHADO = "fechado"

# --- Schemas Pydantic ---
class TicketCreate(BaseModel):
    titulo: str = Field(..., min_length=5, max_length=150)
    descricao: str = Field(..., min_length=10)
    solicitante: str = Field(..., description="Login ou e-mail do solicitante")
    categoria: str = Field(..., example="Infraestrutura")
    prioridade: PrioridadeEnum = PrioridadeEnum.MEDIA
    responsavel: Optional[str] = None

class InteractionCreate(BaseModel):
    autor: str
    mensagem: str = Field(..., min_length=1)
    tipo: str = Field(default="comentario", description="comentario | auditoria")

class TicketUpdate(BaseModel):
    situacao: Optional[SituacaoEnum] = None
    responsavel: Optional[str] = None
    prioridade: Optional[PrioridadeEnum] = None
    autor_alteracao: str = Field(..., description="Quem realizou a alteração")

# --- Gerenciamento de Conexões e Índices ---
db_client: AsyncIOMotorClient = None
db = None
redis_client: redis.Redis = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_client, db, redis_client
    db_client = AsyncIOMotorClient(MONGO_URI)
    db = db_client[DB_NAME]
    redis_client = redis.from_url(REDIS_URL, decode_responses=True)

    # Criação automática dos índices no MongoDB
    await db.tickets.create_index([("situacao", 1), ("prioridade_peso", -1), ("atualizado_em", -1)])
    await db.tickets.create_index([("responsavel", 1), ("situacao", 1)])
    await db.tickets.create_index([("solicitante", 1), ("criado_em", -1)])
    await db.ticket_interactions.create_index([("ticket_id", 1), ("criado_em", -1)])

    yield

    db_client.close()
    await redis_client.aclose()

app = FastAPI(
    title="API de Chamados Internos (MongoDB + Redis)",
    description="Projeto de Sistemas de Banco de Dados II",
    version="1.0.0",
    lifespan=lifespan
)

# --- Funções Auxiliares ---
def serialize_doc(doc: dict) -> dict:
    if not doc:
        return None
    doc["id"] = str(doc.pop("_id"))
    for k, v in doc.items():
        if isinstance(v, datetime):
            doc[k] = v.isoformat()
    return doc

async def invalidar_cache_e_atualizar_fila(ticket_id: str, ticket_doc: dict):
    """Invalida o cache do dashboard e atualiza o Sorted Set de urgência no Redis."""
    await redis_client.delete("dashboard:summary")
    
    situacao = ticket_doc.get("situacao")
    if situacao in [SituacaoEnum.ABERTO, SituacaoEnum.EM_ANDAMENTO, SituacaoEnum.AGUARDANDO_USUARIO]:
        peso = ticket_doc.get("prioridade_peso", 1)
        # Score combina peso da prioridade + inverso do timestamp para desempate FIFO
        ts = int(datetime.now(timezone.utc).timestamp())
        score = (peso * 10_000_000_000) + (10_000_000_000 - ts)
        await redis_client.zadd("tickets:urgent_queue", {ticket_id: score})
    else:
        await redis_client.zrem("tickets:urgent_queue", ticket_id)

# --- Endpoints da API ---

@app.post("/chamados", status_code=201, tags=["Chamados"])
async def criar_chamado(payload: TicketCreate):
    agora = datetime.now(timezone.utc)
    doc = {
        "titulo": payload.titulo,
        "descricao": payload.descricao,
        "solicitante": payload.solicitante,
        "categoria": payload.categoria,
        "prioridade": payload.prioridade.value,
        "prioridade_peso": PRIORIDADE_PESO[payload.prioridade],
        "situacao": SituacaoEnum.ABERTO.value,
        "responsavel": payload.responsavel,
        "criado_em": agora,
        "atualizado_em": agora,
        "total_interacoes": 1,
        "ultimas_interacoes": [
            {
                "autor": payload.solicitante,
                "mensagem": payload.descricao,
                "tipo": "abertura",
                "criado_em": agora.isoformat()
            }
        ]
    }
    res = await db.tickets.insert_one(doc)
    ticket_id = str(res.inserted_id)

    # Registra também na collection dedicada de histórico
    await db.ticket_interactions.insert_one({
        "ticket_id": ticket_id,
        "autor": payload.solicitante,
        "mensagem": payload.descricao,
        "tipo": "abertura",
        "criado_em": agora
    })

    await invalidar_cache_e_atualizar_fila(ticket_id, doc)
    doc["_id"] = res.inserted_id
    return serialize_doc(doc)

@app.post("/chamados/{ticket_id}/interacoes", status_code=201, tags=["Interações"])
async def adicionar_interacao(ticket_id: str, payload: InteractionCreate):
    if not ObjectId.is_valid(ticket_id):
        raise HTTPException(status_code=400, detail="ID de chamado inválido")

    agora = datetime.now(timezone.utc)
    interacao_doc = {
        "ticket_id": ticket_id,
        "autor": payload.autor,
        "mensagem": payload.mensagem,
        "tipo": payload.tipo,
        "criado_em": agora
    }
    await db.ticket_interactions.insert_one(interacao_doc)

    # Atualiza o documento principal mantendo apenas as 3 últimas no Subset
    preview_item = {
        "autor": payload.autor,
        "mensagem": payload.mensagem,
        "tipo": payload.tipo,
        "criado_em": agora.isoformat()
    }
    ticket = await db.tickets.find_one_and_update(
        {"_id": ObjectId(ticket_id)},
        {
            "$set": {"atualizado_em": agora},
            "$inc": {"total_interacoes": 1},
            "$push": {
                "ultimas_interacoes": {
                    "$each": [preview_item],
                    "$slice": -3
                }
            }
        },
        return_document=True
    )
    if not ticket:
        raise HTTPException(status_code=404, detail="Chamado não encontrado")

    await redis_client.delete("dashboard:summary")
    return {"status": "Interação registrada", "total_interacoes": ticket["total_interacoes"]}

@app.patch("/chamados/{ticket_id}", tags=["Chamados"])
async def atualizar_chamado(ticket_id: str, payload: TicketUpdate):
    if not ObjectId.is_valid(ticket_id):
        raise HTTPException(status_code=400, detail="ID de chamado inválido")

    updates = {}
    logs = []

    if payload.situacao:
        updates["situacao"] = payload.situacao.value
        logs.append(f"Situação alterada para '{payload.situacao.value}'")
    if payload.responsavel is not None:
        updates["responsavel"] = payload.responsavel
        logs.append(f"Responsável atribuído: '{payload.responsavel}'")
    if payload.prioridade:
        updates["prioridade"] = payload.prioridade.value
        updates["prioridade_peso"] = PRIORIDADE_PESO[payload.prioridade]
        logs.append(f"Prioridade alterada para '{payload.prioridade.value}'")

    if not updates:
        raise HTTPException(status_code=400, detail="Nenhum campo para atualizar")

    agora = datetime.now(timezone.utc)
    updates["atualizado_em"] = agora
    mensagem_log = " | ".join(logs)

    ticket = await db.tickets.find_one_and_update(
        {"_id": ObjectId(ticket_id)},
        {
            "$set": updates,
            "$inc": {"total_interacoes": 1},
            "$push": {
                "ultimas_interacoes": {
                    "$each": [{"autor": payload.autor_alteracao, "mensagem": mensagem_log, "tipo": "auditoria", "criado_em": agora.isoformat()}],
                    "$slice": -3
                }
            }
        },
        return_document=True
    )

    if not ticket:
        raise HTTPException(status_code=404, detail="Chamado não encontrado")

    await db.ticket_interactions.insert_one({
        "ticket_id": ticket_id,
        "autor": payload.autor_alteracao,
        "mensagem": mensagem_log,
        "tipo": "auditoria",
        "criado_em": agora
    })

    await invalidar_cache_e_atualizar_fila(ticket_id, ticket)
    return serialize_doc(ticket)

@app.get("/chamados/{ticket_id}", tags=["Consultas"])
async def consultar_chamado(
    ticket_id: str,
    incluir_historico_completo: bool = Query(False, description="Busca todas as mensagens na collection de histórico"),
    limite_historico: int = Query(50, ge=1, le=500)
):
    if not ObjectId.is_valid(ticket_id):
        raise HTTPException(status_code=400, detail="ID de chamado inválido")

    ticket = await db.tickets.find_one({"_id": ObjectId(ticket_id)})
    if not ticket:
        raise HTTPException(status_code=404, detail="Chamado não encontrado")

    resultado = serialize_doc(ticket)

    if incluir_historico_completo:
        cursor = db.ticket_interactions.find({"ticket_id": ticket_id}).sort("criado_em", 1).limit(limite_historico)
        historico = [serialize_doc(doc) async for doc in cursor]
        resultado["historico_completo"] = historico

    return resultado

@app.get("/chamados", tags=["Consultas"])
async def listar_chamados(
    situacao: Optional[SituacaoEnum] = None,
    prioridade: Optional[PrioridadeEnum] = None,
    solicitante: Optional[str] = None,
    responsavel: Optional[str] = None,
    limite: int = Query(20, ge=1, le=100)
):
    filtro = {}
    if situacao:
        filtro["situacao"] = situacao.value
    if prioridade:
        filtro["prioridade"] = prioridade.value
    if solicitante:
        filtro["solicitante"] = solicitante
    if responsavel:
        filtro["responsavel"] = responsavel

    cursor = db.tickets.find(filtro).sort([("prioridade_peso", -1), ("atualizado_em", -1)]).limit(limite)
    return [serialize_doc(doc) async for doc in cursor]

@app.get("/chamados/fila/urgentes", tags=["Painel Operacional"])
async def recuperar_mais_urgentes(limite: int = Query(5, ge=1, le=50)):
    """Consulta o Sorted Set (ZSET) no Redis para obter os IDs mais críticos em O(log N)."""
    ids_urgentes = await redis_client.zrevrange("tickets:urgent_queue", 0, limite - 1)
    if not ids_urgentes:
        return []

    object_ids = [ObjectId(tid) for tid in ids_urgentes if ObjectId.is_valid(tid)]
    docs = await db.tickets.find({"_id": {"$in": object_ids}}).to_list(length=limite)
    
    # Mantém a ordenação exata retornada pelo Redis
    mapa_docs = {str(d["_id"]): serialize_doc(d) for d in docs}
    return [mapa_docs[tid] for tid in ids_urgentes if tid in mapa_docs]

@app.get("/painel/resumo", tags=["Painel Operacional"])
async def painel_operacional():
    """Retorna métricas consolidadas com Cache-Aside no Redis (TTL 30s)."""
    cache_key = "dashboard:summary"
    cached_data = await redis_client.get(cache_key)
    if cached_data:
        return {"fonte": "redis_cache", "dados": json.loads(cached_data)}

    # Agregações no MongoDB caso não esteja em cache
    pipeline_status = [{"$group": {"_id": "$situacao", "total": {"$sum": 1}}}]
    por_status = {doc["_id"]: doc["total"] async for doc in db.tickets.aggregate(pipeline_status)}

    pipeline_atendente = [
        {"$match": {"situacao": {"$in": ["aberto", "em_andamento"]}, "responsavel": {"$ne": None}}},
        {"$group": {"_id": "$responsavel", "chamados_ativos": {"$sum": 1}}}
    ]
    por_atendente = {doc["_id"]: doc["chamados_ativos"] async for doc in db.tickets.aggregate(pipeline_atendente)}

    cursor_recentes = db.tickets.find().sort("atualizado_em", -1).limit(5)
    recentes = [
        {"id": str(d["_id"]), "titulo": d["titulo"], "situacao": d["situacao"], "prioridade": d["prioridade"]}
        async for d in cursor_recentes
    ]

    resumo = {
        "contagem_por_situacao": por_status,
        "carga_por_atendente": por_atendente,
        "atualizados_recentemente": recentes
    }

    await redis_client.setex(cache_key, 30, json.dumps(resumo))
    return {"fonte": "mongodb_aggregation", "dados": resumo}
