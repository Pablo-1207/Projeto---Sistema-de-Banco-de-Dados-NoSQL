import asyncio
import httpx

API_URL = "http://localhost:8000"

async def popular():
    async with httpx.AsyncClient(timeout=30.0) as client:
        chamados_iniciais = [
            {
                "titulo": "Servidor ERP fora do ar na filial",
                "descricao": "Nenhum usuário consegue faturar notas fiscais desde 08:00.",
                "solicitante": "carlos.silva@empresa.com",
                "categoria": "Infraestrutura",
                "prioridade": "critica",
                "responsavel": "ana.devops"
            },
            {
                "titulo": "Erro ao gerar relatório financeiro mensal",
                "descricao": "Timeout ao exportar planilha consolidada.",
                "solicitante": "mariana.costa@empresa.com",
                "categoria": "Sistemas",
                "prioridade": "alta",
                "responsavel": "pedro.suporte"
            },
            {
                "titulo": "Solicitação de acesso ao repositório Git",
                "descricao": "Novo desenvolvedor precisa de permissão de leitura.",
                "solicitante": "lucas.dev@empresa.com",
                "categoria": "Acessos",
                "prioridade": "baixa",
                "responsavel": "ana.devops"
            },
            {
                "titulo": "Lentidão na VPN corporativa",
                "descricao": "Quedas constantes durante reuniões.",
                "solicitante": "carlos.silva@empresa.com",
                "categoria": "Redes",
                "prioridade": "media",
                "responsavel": None
            }
        ]

        ids_criados = []
        for ch in chamados_iniciais:
            r = await client.post(f"{API_URL}/chamados", json=ch)
            data = r.json()
            ids_criados.append(data["id"])
            print(f"Criado: {data['titulo']} (ID: {data['id']})")

        # Simula um chamado antigo com alto volume de interações (120 mensagens)
        chamado_longo = ids_criados[1]
        print(f"Inserindo 120 interações no chamado {chamado_longo}...")
        for i in range(1, 121):
            await client.post(
                f"{API_URL}/chamados/{chamado_longo}/interacoes",
                json={
                    "autor": "pedro.suporte" if i % 2 == 0 else "mariana.costa@empresa.com",
                    "mensagem": f"Atualização de acompanhamento #{i} - análise de logs em andamento.",
                    "tipo": "comentario"
                }
            )
        print("Carga inicial concluída com sucesso!")

if __name__ == "__main__":
    asyncio.run(popular())

