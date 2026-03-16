# src/infrastructure/supabase_client.py

import time
from typing import List, Dict, Any, Optional
from supabase import create_client, Client
from src.config import CONFIG
from src.infrastructure.logging import logger

class SupabaseRepository:
    def __init__(self):
        """
        Cliente Supabase configurado para o Schema SQL de Pedidos TOTVS.
        """
        if not CONFIG.SUPABASE_URL or not CONFIG.SUPABASE_KEY:
            raise ValueError("[CONFIG] Faltam SUPABASE_URL e SUPABASE_KEY no .env")

        try:
            self.client: Client = create_client(CONFIG.SUPABASE_URL, CONFIG.SUPABASE_KEY)
            self.table_vendas = "vendas" # Ou "pedidos", ajuste conforme o nome da sua tabela no Supabase
            self.table_logs = "logs_importacao"
        except Exception as e:
            logger.critical(f"[SUPABASE] Falha ao inicializar cliente: {e}")
            raise

    def criar_log_importacao(self, vendedor: str, mes: str, arquivo: str, qtd: int) -> Optional[str]:
        """Cria o log e retorna o UUID (string) gerado pelo banco."""
        data = {
            "vendedor_nome": vendedor,
            "arquivo_nome": arquivo,
            "mes_referencia": str(mes),
            "linhas_processadas": qtd,
            "status": "PROCESSANDO",
            "data_processamento": time.strftime('%Y-%m-%d %H:%M:%S')
        }
        
        for tentativa in range(3):
            try:
                res = self.client.table(self.table_logs).insert(data).execute()
                if res.data and len(res.data) > 0:
                    return res.data[0]['id']
                return None
            except Exception as e:
                if "10035" in str(e) and tentativa < 2:
                    time.sleep(1.5) # Pausa para o Windows liberar a porta de rede
                    continue
                logger.error(f"[SUPABASE] Erro ao criar log de importacao: {e}")
                return None

    def finalizar_log_importacao(self, log_id: str, status: str, erro: str = None):
        """Atualiza o status do log de importação ao final do processo."""
        if not log_id: return
        
        update_data = {"status": status}
        if erro:
            update_data["mensagem_erro"] = erro[:500] 

        for tentativa in range(3):
            try:
                self.client.table(self.table_logs).update(update_data).eq("id", log_id).execute()
                return # Se deu certo, sai do loop
            except Exception as e:
                if "10035" in str(e) and tentativa < 2:
                    time.sleep(1.5)
                    continue
                logger.error(f"[SUPABASE] Erro ao finalizar log {log_id}: {e}")
                break

    def upsert_vendedores(self, pedidos: List[Dict[str, Any]]) -> bool:
        """
        Cadastra novos vendedores da TOTVS sem sobrescrever os nomes de exibição
        escolhidos pelo administrador no banco de dados.
        """
        if not pedidos: 
            return True

        try:
            # 1. Busca os vendedores que já existem no banco para comparar
            res_existentes = self.client.table("vendedores").select("nome_planilha").execute()
            nomes_no_banco = {v["nome_planilha"] for v in res_existentes.data} if res_existentes.data else set()

            vendedores_novos = {}
            
            for p in pedidos:
                seller_name = str(p.get("sellername", "")).strip()
                seller_id_str = str(p.get("sellerid", "")).strip()
                
                if not seller_name or seller_name in nomes_no_banco:
                    continue

                # Se o vendedor não existe no banco, preparamos para inserir
                if seller_name not in vendedores_novos:
                    # O nome_exibicao é criado apenas na primeira vez
                    vendedores_novos[seller_name] = {
                        "nome_planilha": seller_name,
                        "nome_exibicao": seller_name.title(), 
                        "ativo": True
                    }
                    
                    # Adiciona o código se ele existir
                    try:
                        if seller_id_str:
                            vendedores_novos[seller_name]["codigo_vendedor"] = float(seller_id_str)
                    except ValueError:
                        pass

            lista_para_inserir = list(vendedores_novos.values())
            
            if not lista_para_inserir:
                return True # Nada de novo para inserir

            # 2. Realiza apenas o INSERT dos novos (sem atualizar os antigos)
            self.client.table("vendedores").insert(lista_para_inserir).execute()
            logger.info(f"[SUPABASE] {len(lista_para_inserir)} novos vendedores cadastrados.")
            
            return True
        except Exception as e:
            logger.error(f"[SUPABASE] Erro ao sincronizar novos vendedores: {e}")
            return False

    def upsert_pedidos(self, pedidos: List[Dict[str, Any]]) -> bool:
        """
        Envia pedidos ao Supabase separando NOVOS de ATUALIZADOS.

        Regra crítica para valor_pendente:
        - NOVO (tipo_registro == "NOVO"):
            valor_pendente = valor_pedido  (pedido recém-nascido, ainda sem NF)
        - ATUALIZADO (tipo_registro == "ATUALIZADO"):
            valor_pendente NÃO é enviado no upsert.
            O Supabase preserva o valor já registrado (que pode ter sido
            reduzido pelo faturamento parcial de NFs), evitando o reset indevido.

        Utiliza 'id_unico_linha' como chave de conflito.
        Possui retentativa automática contra WinError 10035.
        """
        if not pedidos:
            return True

        novos: List[Dict[str, Any]] = []
        atualizados: List[Dict[str, Any]] = []
        ids_vistos: set = set()

        for p in pedidos:
            order_id = str(p.get("orderid", "")).strip()
            if not order_id:
                continue

            id_unico = p.get("id_unico_linha") or f"TOTVS-{order_id}"

            if id_unico in ids_vistos:
                continue
            ids_vistos.add(id_unico)

            try:
                valor_pedido = float(p.get("amount") or 0.0)
            except (ValueError, TypeError):
                valor_pedido = 0.0

            try:
                ano_ref = int(p.get("ano_referencia") or 2026)
            except (ValueError, TypeError):
                ano_ref = 2026

            # Campos comuns a NOVO e ATUALIZADO
            registro_base = {
                "importacao_id": p.get("importacao_id"),
                "pv": order_id,
                "data_venda": p.get("issuedate"),
                "cliente": p.get("customername"),
                "vendedor_nome_origem": p.get("sellername"),
                "vendedor_oficial": p.get("sellername"),
                "valor_pedido": valor_pedido,
                # valor_comissao não é sobrescrito aqui para preservar
                # atualizações feitas pelo endpoint de comissões
                "mes_referencia": str(p.get("mes_referencia", "")),
                "ano_referencia": ano_ref,
                "status": p.get("status", "ATIVO"),
                "tipo_registro": p.get("tipo_registro", "CORRENTE"),
                "id_unico_linha": id_unico,
            }

            if p.get("tipo_registro") == "NOVO":
                # Pedido novo: valor_pendente começa igual ao valor total (sem NF ainda)
                registro_base["valor_pendente"] = valor_pedido
                registro_base["valor_comissao"] = 0.0
                novos.append(registro_base)
            else:
                # Pedido atualizado: NÃO sobrescreve valor_pendente nem valor_comissao.
                # O Supabase mantém o valor atual da coluna via EXCLUDED na constraint.
                atualizados.append(registro_base)

        if not novos and not atualizados:
            return True

        return self._executar_upserts(novos, atualizados)

    def _executar_upserts(
        self,
        novos: List[Dict[str, Any]],
        atualizados: List[Dict[str, Any]],
    ) -> bool:
        """
        Executa upsert em dois lotes distintos:
        - novos: inclui valor_pendente e valor_comissao
        - atualizados: omite valor_pendente e valor_comissao (preserva valores do banco)

        Para "atualizados", usa ignoreDuplicates=False com on_conflict para atualizar
        apenas os campos enviados, sem tocar nas colunas omitidas.
        """
        max_tentativas = 3
        sucesso = True

        for lote, descricao in ((novos, "NOVOS"), (atualizados, "ATUALIZADOS")):
            if not lote:
                continue

            for tentativa in range(max_tentativas):
                try:
                    self.client.table(self.table_vendas).upsert(
                        lote,
                        on_conflict="id_unico_linha",
                        # ignoreDuplicates=False garante que o UPDATE
                        # acontece para os campos presentes no payload,
                        # sem afetar colunas não enviadas (como valor_pendente
                        # no lote de atualizados)
                        ignore_duplicates=False,
                    ).execute()

                    logger.info(
                        f"[SUPABASE] Lote {descricao}: {len(lote)} registro(s) enviados com sucesso."
                    )
                    time.sleep(0.5)
                    break  # sucesso — sai do loop de tentativas

                except Exception as e:
                    erro_msg = str(e)
                    if "10035" in erro_msg and tentativa < max_tentativas - 1:
                        logger.warning(
                            f"[SUPABASE] Gargalo de rede (10035) no lote {descricao}. "
                            f"Tentativa {tentativa + 1}/{max_tentativas}. Aguardando 1.5s..."
                        )
                        time.sleep(1.5)
                        continue

                    logger.error(
                        f"[SUPABASE] Erro definitivo no lote {descricao} "
                        f"(tentativa {tentativa + 1}): {erro_msg}"
                    )
                    sucesso = False
                    break

        return sucesso

# src/infrastructure/supabase_client.py

# import json
# import time
# import uuid
# from typing import List, Dict, Any, Optional
# from src.config import CONFIG
# from src.infrastructure.logging import logger

# class SupabaseRepository:
#     def __init__(self):
#         """
#         [MODO DE TESTE ATIVADO]
#         Cliente simulado. Nenhuma conexao real com o Supabase sera feita.
#         Os dados serao salvos em arquivos JSON locais na pasta 'data/json_tests'.
#         """
#         logger.info("[MOCK] Inicializando SupabaseRepository em MODO DE TESTE (JSON Local).")
        
#         # Cria a pasta para salvar os testes se ela nao existir
#         self.output_dir = CONFIG.BASE_DIR / "data" / "json_tests"
#         self.output_dir.mkdir(parents=True, exist_ok=True)

#     def criar_log_importacao(self, vendedor: str, mes: str, arquivo: str, qtd: int) -> Optional[str]:
#         """Simula a criacao do log no banco retornando um UUID falso."""
#         dummy_id = str(uuid.uuid4())
#         logger.info(f"[MOCK] Criando log falso de importacao para {vendedor}. ID gerado: {dummy_id}")
#         return dummy_id

#     def finalizar_log_importacao(self, log_id: str, status: str, erro: str = None):
#         """Simula a finalizacao do log."""
#         logger.info(f"[MOCK] Finalizando log falso {log_id} com status: {status}")

#     def upsert_pedidos(self, pedidos: List[Dict[str, Any]]) -> bool:
#         """
#         Em vez de enviar para a nuvem, formata os dados e salva em um arquivo JSON.
#         """
#         if not pedidos:
#             return True

#         pedidos_formatados = []
#         ids_vistos = set()

#         # O laco simula a formatacao exata que iria para o banco real
#         for p in pedidos:
#             id_unico = p.get("orderid")
            
#             if id_unico in ids_vistos:
#                 continue
#             ids_vistos.add(id_unico)

#             registro = {
#                 "importacao_id": p.get("importacao_id"),
#                 "orderid": id_unico,
#                 "issuedate": p.get("issuedate"),
#                 "sellerid": p.get("sellerid"),
#                 "amount": float(p.get("amount", 0.0)),
#                 "sellername": p.get("sellername"),
#                 "customername": p.get("customername"),
#                 "mes_referencia": str(p.get("mes_referencia", "")),
#                 "ano_referencia": p.get("ano_referencia", 2026),
#                 "status": p.get("status", "ATIVO"),
#                 "tipo_registro": p.get("tipo_registro", "NOVO"),
#                 "hash_controle": p.get("_hash", "")
#             }
#             pedidos_formatados.append(registro)

#         # Gera um nome de arquivo unico baseado no timestamp atual
#         timestamp_atual = time.strftime("%Y%m%d_%H%M%S")
#         nome_arquivo = f"mock_payload_{timestamp_atual}.json"
#         caminho_arquivo = self.output_dir / nome_arquivo

#         try:
#             # Salva o arquivo JSON com indentacao para facilitar o estudo e leitura
#             with open(caminho_arquivo, "w", encoding="utf-8") as f:
#                 json.dump(pedidos_formatados, f, ensure_ascii=False, indent=4)
                
#             logger.info(f"[MOCK] Sucesso. {len(pedidos_formatados)} pedidos salvos localmente em: {caminho_arquivo}")
            
#             # Simula a latencia de rede de uma chamada real a API
#             time.sleep(0.5) 
#             return True

#         except Exception as e:
#             logger.error(f"[MOCK] Erro ao salvar arquivo JSON local: {e}")
#             return False