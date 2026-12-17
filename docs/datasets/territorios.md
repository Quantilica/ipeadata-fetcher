---
dataset:
  id: "territorios"
  fonte: "ipeadata"
  titulo: "Territórios do Ipeadata"
  resumo: "Territórios (Brasil, regiões, estados, municípios, AMCs e outros) a que se referem os valores das séries regionais e sociais."
  orgao: "Instituto de Pesquisa Econômica Aplicada (Ipea)"
  pagina_oficial: "http://www.ipeadata.gov.br/api/"
  licenca: "Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx"
  periodicidade: "atualizada pelo Ipea quando a lista muda; um retrato por coleta"
  cobertura: {inicio: "2026-11", fim: "2026-11"}
  unidade: "um território dentro de um nível territorial"
  granularidade: {espacial: "Brasil, regiões, estados, mesorregiões, microrregiões, municípios, AMCs e outros níveis", temporal: "não se aplica"}
  formato_bruto: "JSON da API OData v4 do Ipeadata (`{\"value\": [...]}`), UTF-8, nomes de campo em maiúsculas"
  lake: {estado: convertido, particoes: [], chave: [nome_nivel_territorial, codigo_territorio], colunas: 7}
  unidades_de_medida:
    area_territorio: "km²"
  dados_pessoais: "nenhum"
  eras: []
  revisado_em: "2026-12-17"
  versao_fetcher: "0.3.2"
---

# Territórios do Ipeadata

## Resumo

Os territórios dão nome, código e área aos lugares dos valores regionais e sociais. Um território é identificado pelo par nível e código (`nome_nivel_territorial`, `codigo_territorio`); só o código não basta.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `ipeadata/territorios` |
| Órgão | Instituto de Pesquisa Econômica Aplicada (Ipea) |
| Página oficial | http://www.ipeadata.gov.br/api/ |
| Licença | Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx |
| Periodicidade | atualizada pelo Ipea quando a lista muda; um retrato por coleta |
| Cobertura | 2026-11 a 2026-11 |
| Unidade (uma linha) | um território dentro de um nível territorial |
| Granularidade | espacial: Brasil, regiões, estados, mesorregiões, microrregiões, municípios, AMCs e outros níveis; temporal: não se aplica |
| Formato bruto | JSON da API OData v4 do Ipeadata (`{"value": [...]}`), UTF-8, nomes de campo em maiúsculas |
| Estado no lake | convertido |
| Partições | — |
| Chave | `nome_nivel_territorial`, `codigo_territorio` |
| Colunas | 7 |
| Unidades de medida | `area_territorio`: km² |
| Dados pessoais | nenhum |
| Eras | nenhuma |
| Revisado em | 2026-12-17 |
| Versão do fetcher | 0.3.2 |

## Origem e coleta

- O fetcher chama a API OData v4 do Ipeadata (`http://www.ipeadata.gov.br/api/odata4/`) e grava a resposta como JSON na pasta `dimensoes/`, com o nome `territorios@20261105.json`. O carimbo é fixo e não é a data da coleta: os endpoints não informam versão, e o carimbo fixo faz o arquivo ser substituído no mesmo lugar quando a dimensão muda.
- O conversor lê a lista `value` do JSON e grava um único Parquet.
- Entidade da API: `Territorios`. O arquivo no bruto tinha 3,3 MB em 2026-11-10.

## Conteúdo

- Uma linha por território. Amostra de 2026-11-10: 19.668 linhas em 16 níveis (`nome_nivel_territorial`): Municípios 5.597, AMC 91-00 4.267, AMC 70-00 3.659, AMC 60-00 2.407, AMC 40-00 1.275, AMC 20-00 953, Microrregiões 558, AMC 1872-00 432, Países 231, Mesorregiões 137, Regiões Metropolitanas 107, Estados 27, Área metropolitana 11, Regiões 5, Brasil 1 e um registro com nível vazio (`(não definido)`).
- As AMCs (áreas mínimas comparáveis) são recortes territoriais comparáveis no tempo, conforme o dicionário de conceitos do Ipeadata; `e_nivel_amc` marca os níveis desse tipo.

## Variáveis

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `nome_nivel_territorial` | `NIVNOME` | texto | Nome do nível territorial: Brasil, Regiões, Estados, Mesorregiões, Microrregiões, Municípios, Regiões Metropolitanas, Área metropolitana, Países, AMC 20-00, AMC 40-00 e outros; vazio em um registro (o território não definido). | — | — |
| `codigo_territorio` | `TERCODIGO` | texto | Código do território dentro do nível: código do IBGE para Brasil, Região, Estado, Mesorregião, Microrregião e Município; para os demais níveis é o valor de uma coluna de uso interno do Ipeadata. Texto; 0 para o Brasil. | — | — |
| `nome_territorio` | `TERNOME` | texto | Nome do território. | — | — |
| `nome_padrao_territorio` | `TERNOMEPADRAO` | texto | Nome padrão do território: em maiúsculas e sem acentos (algumas linhas de países mantêm acento). | — | — |
| `e_capital` | `TERCAPITAL` | lógico | Verdadeiro quando o território é capital; nulo onde a fonte não informa. | — | — |
| `area_territorio` | `TERAREA` | número | Área do território; nula onde a fonte não informa. | km² | — |
| `e_nivel_amc` | `NIVAMC` | lógico | Verdadeiro quando o nível é do tipo AMC (área mínima comparável). | — | — |

## No lake

- Dataset `ipeadata/territorios`, sem partição; um Parquet `territorios.parquet`.
- Chave: (`nome_nivel_territorial`, `codigo_territorio`). Na amostra o nível vazio aparece em uma linha com `codigo_territorio` vazio (nulo no lake).
- Os nomes e os tipos das colunas vêm do contrato de colunas do fetcher (`contratos/<dataset_id>.columns.toml`), que também guarda a chave de cada coluna na fonte. Uma chave nova na fonte faz a conversão do arquivo falhar até o contrato declará-la; um valor fora do tipo declarado também (só uma fração mínima, 0,1%, vira nulo, e a contagem fica no rodapé do Parquet, `quantilica.cast_nulls`).
- `codigo_territorio` é texto (pode ter zeros à esquerda); `e_capital` e `e_nivel_amc` são lógicos; `area_territorio` é `float64`, em km².
- Nulos (2026-12-17): `e_capital` 5.385, `area_territorio` 345, `e_nivel_amc` 1. O território "não definido" tem nível e código vazios na fonte, e o texto vazio vira nulo.

## Cuidados de uso

- **O código sozinho não identifica.** `codigo_territorio` repete entre níveis (quando `e_nivel_amc` é falso não repete, segundo a API; quando é verdadeiro pode repetir). Junte sempre por `nome_nivel_territorial` e `codigo_territorio`.
- **Nível dos valores.** Em `valores_regional` o nível vem em `nome_nivel_territorial` com os nomes originais (`Municípios`); a partição `nivel` usa a forma sem acento e sem espaço (`Municipios`). Para juntar com esta tabela use a coluna `nome_nivel_territorial`.
- **Código do IBGE só em alguns níveis.** Para AMCs e outros níveis `codigo_territorio` é um código interno do Ipeadata.
- **Retrato, sem histórico.** A dimensão é a lista vigente na data da coleta (2026-11-05); mudanças anteriores não ficam registradas.
- **Nomes de coluna.** O lake usa nomes descritivos em português, não os da API (`SERNOME` vira `nome_serie`); a tabela Variáveis mostra a chave de cada coluna na fonte.

## Exemplos

Municípios de uma UF com a área:

```python
import duckdb

duckdb.sql("""
    SELECT codigo_territorio, nome_territorio, area_territorio
    FROM read_parquet('lake/ipeadata/territorios/*.parquet')
    WHERE nome_nivel_territorial = 'Municípios' AND codigo_territorio LIKE '35%'
    ORDER BY area_territorio DESC LIMIT 10
""").show()
```

## Referências

- API do Ipeadata (entidade Território): http://www.ipeadata.gov.br/api/
