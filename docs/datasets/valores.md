---
dataset:
  id: "valores"
  fonte: "ipeadata"
  titulo: "Valores das séries macroeconômicas do Ipeadata"
  resumo: "Observações (data e valor) das séries macroeconômicas do Ipeadata, uma linha por série e data."
  orgao: "Instituto de Pesquisa Econômica Aplicada (Ipea)"
  pagina_oficial: "http://www.ipeadata.gov.br/api/"
  licenca: "Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx"
  periodicidade: "varia por série (diária a decenal; ver `series.nome_periodicidade`); o Ipeadata registra a última carga em `series.data_hora_atualizacao`"
  cobertura: {inicio: "1808", fim: "em-curso"}
  unidade: "valor de uma série numérica macroeconômica em uma data"
  granularidade: {espacial: "Brasil (maioria), Estados Unidos e Mundial", temporal: "da data da observação: dia a década, conforme a série"}
  formato_bruto: "JSON da API OData v4 do Ipeadata (função `ValoresSerie`), um arquivo por série"
  lake: {estado: convertido, particoes: [base, periodicidade, ano], chave: [codigo_serie, data], colunas: 6}
  unidades_de_medida:
    valor: "varia por série (series.nome_unidade e series.nome_multiplicador)"
  dados_pessoais: "nenhum"
  eras: []
  revisado_em: "2026-12-17"
  versao_fetcher: "0.3.2"
---

# Valores das séries macroeconômicas do Ipeadata

## Resumo

Os valores das séries macroeconômicas do Ipeadata (câmbio, juros, preços, produção, contas públicas, entre outras) numa tabela só: uma linha por série e data. Cada série tem sua periodicidade, unidade e fonte, descritas em `series`.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `ipeadata/valores` |
| Órgão | Instituto de Pesquisa Econômica Aplicada (Ipea) |
| Página oficial | http://www.ipeadata.gov.br/api/ |
| Licença | Termo de Direitos de Uso do Ipeadata: o conteúdo é informação pública que pode ser livremente distribuída e copiada, com obrigação de citar a fonte Ipeadata; sem garantia de exatidão; http://www.ipeadata.gov.br/iframe_direitouso.aspx |
| Periodicidade | varia por série (diária a decenal; ver `series.nome_periodicidade`); o Ipeadata registra a última carga em `series.data_hora_atualizacao` |
| Cobertura | 1808 a em-curso |
| Unidade (uma linha) | valor de uma série numérica macroeconômica em uma data |
| Granularidade | espacial: Brasil (maioria), Estados Unidos e Mundial; temporal: da data da observação: dia a década, conforme a série |
| Formato bruto | JSON da API OData v4 do Ipeadata (função `ValoresSerie`), um arquivo por série |
| Estado no lake | convertido |
| Partições | `base`, `periodicidade`, `ano` |
| Chave | `codigo_serie`, `data` |
| Colunas | 6 |
| Unidades de medida | `valor`: varia por série (series.nome_unidade e series.nome_multiplicador) |
| Dados pessoais | nenhum |
| Eras | nenhuma |
| Revisado em | 2026-12-17 |
| Versão do fetcher | 0.3.2 |

## Origem e coleta

- O fetcher consulta a função `ValoresSerie(SERCODIGO='<código>')` da API OData v4 do Ipeadata e grava uma resposta JSON por série, com o nome `<SERCODIGO>@AAAAMMDD.json`. As séries estão em duas pastas do bruto: `macro/` (220 códigos em 2026-11-10) e `series/` (3.962 códigos).
- A pasta `regional/` e `social/` guardam séries regionais e sociais, que vão para `valores_regional`.
- Cada série pode ter várias versões com carimbos diferentes; o conversor escolhe a mais recente. Se a mesma série existe em mais de uma pasta, vale só a cópia de carimbo mais recente, de qualquer pasta (as outras são ignoradas e registradas no log).
- Arquivos de valores no bruto em 2026-11-10: 3.962 códigos em `series/`, 220 em `macro/` (40 com mais de uma versão), 166 em `regional/` e 2 em `social/`.

## Conteúdo

- Uma linha por série e data. Na amostra de 7 séries macroeconômicas: 15.370 linhas, 14.476 datas distintas de 1808-08-01 a 2026-11-05, nenhuma chave repetida.
- Das 15.370 linhas da amostra, 5.600 (36%) têm valor nulo, a maior parte na taxa diária da Anbima (`ANBIMA366_TJTLN12366`).
- A cobertura de cada série varia: o catálogo não traz a data inicial; ela só se vê nos valores. A menor data observada na amostra (1808) não vale para as demais séries.
- Três arquivos de `macro/` (`IGP_IGPM`, `INPC_INPC`, `PIB_PIB`; 136 bytes) têm a lista `value` vazia e seus códigos não estão no catálogo; o conversor os ignora, registra um aviso no log e os conta como pulados (`skipped`).

## Variáveis

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `codigo_serie` | `SERCODIGO` | texto | Código da série, como a fonte publica; junta com codigo_serie do dataset series. É também o valor de _origem. | — | 1944 a 2026 |
| `data` | `VALDATA` | data | Data da observação (o dia, o primeiro dia do mês ou do ano, conforme a periodicidade da série). A fonte entrega o instante da meia-noite com o fuso de Brasília (por exemplo 2020-01-01T00:00:00-03:00, ou -02:00 no horário de verão); o lake guarda a data local escrita, sem deslocar o fuso. | — | 1944 a 2026 |
| `valor` | `VALVALOR` | número | Valor da série na data, como publicado; nulo onde a série não tem observação. A unidade e a escala variam por série (nome_unidade e nome_multiplicador em series). É float64 porque as séries trazem de nenhuma a muitas casas decimais e valores de escalas muito diferentes. | varia por série | 1944 a 2026 |
| `nome_nivel_territorial` | `NIVNOME` | texto | Nome do nível territorial; sempre nulo na base macroeconômica. | — | 1944 a 2026 |
| `codigo_territorio` | `TERCODIGO` | texto | Código do território; sempre nulo na base macroeconômica. | — | 1944 a 2026 |

## No lake

- Dataset `ipeadata/valores`, particionado por `base`, `periodicidade` e `ano` (ano da data da observação, inteiro): `base=macro/periodicidade=mensal/ano=2024/valores_macro_mensal.parquet`, um arquivo por pasta, com as observações de todas as séries daquele ano. A coluna `_origem` traz o código da série de cada linha, e o rodapé do Parquet lista as séries do arquivo (`quantilica.members`, com sha256 e linhas de cada uma). Cada série aparece em tantos arquivos quantos forem os anos que ela cobre. A série com alguma linha sem data AAAA-MM-DD em `data` não é convertida (erro do conversor).
- `base` é `macro`, exceto quando a pasta do bruto se chama `social`; como as séries sociais têm `nome_nivel_territorial` preenchido, elas vão para `valores_regional`, e `base=social` não ocorre na prática.
- `periodicidade` vem do metadado da série (`nome_periodicidade`) em minúsculas e sem acento: `diaria`, `mensal`, `trimestral`, `anual`, `decenal`, `quinquenal`, `quadrienal`, `irregular`, `nao_se_aplica`. Série sem periodicidade nos metadados vai para `periodicidade=__HIVE_DEFAULT_PARTITION__`.
- Chave natural: (`codigo_serie`, `data`), sem repetição na amostra.
- O conversor lê o JSON da série (`ValoresSerie`) e grava `data` como `date`: a fonte entrega a meia-noite com o fuso de Brasília (`2020-01-01T00:00:00-03:00`, ou `-02:00` no horário de verão), e o lake guarda a data local escrita, sem deslocar o fuso (o contrato lê `VALDATA` com o formato `ymd_zero`; o fuso não vai para o lake e o bruto o guarda). `valor` é `float64` (série só com valores inteiros também), nulo onde a série não tem observação.
- Os nomes e os tipos das colunas vêm do contrato de colunas do fetcher (`contratos/<dataset_id>.columns.toml`), que também guarda a chave de cada coluna na fonte. Uma chave nova na fonte faz a conversão do arquivo falhar até o contrato declará-la; um valor fora do tipo declarado também (só uma fração mínima, 0,1%, vira nulo, e a contagem fica no rodapé do Parquet, `quantilica.cast_nulls`).
- Texto vazio em `nome_nivel_territorial` e `codigo_territorio` vira nulo.
- Séries cuja resposta não tem `VALDATA` e `VALVALOR`, e séries vazias, são ignoradas com um aviso no log e contadas como puladas (`skipped`).

## Cuidados de uso

- **Mesma série em mais de uma pasta.** Em 2026-11-10 havia mais de cem códigos em `macro/` e `series/`, 90 em `series/` e `regional/` e 2 em `series/` e `social/`. Todas as cópias iriam para o mesmo destino; o conversor mantém só a de carimbo mais recente. Antes da correção (conversor até a 0.3.2) valia a última pasta em ordem alfabética, mesmo sendo a mais antiga: em `ABRAS12_INVNR12`, a cópia de `macro/` (69 linhas) era substituída pela de `series/` (68). Se o lake foi gerado por versão anterior, reconverta (veja o `CHANGELOG.md`).
- **Unidade e escala por série.** O valor vem como publicado; consulte `series.nome_unidade` e `series.nome_multiplicador` antes de somar ou comparar.
- **Muitos nulos.** 36% das linhas da amostra têm valor nulo (7 séries); filtre ou trate antes de calcular.
- **`data` é a data local.** A fonte entrega a meia-noite com o fuso de Brasília (`-03:00`, ou `-02:00` no horário de verão); o lake guarda só a data, sem converter o fuso. O fuso original continua no bruto.
- **Séries diárias nulas.** A taxa Anbima diária da amostra tem 14.022 linhas, boa parte nulas (feriados e fins de semana).
- **Fontes de terceiros.** O Ipeadata republica séries de outras instituições (campo `series.nome_fonte`); a exatidão é da fonte original, conforme o termo de uso.
- **Séries inativas.** Séries com `series.status_serie = I` já não recebem atualizações.
- **Revisões.** O Ipeadata pode revisar valores passados; o lake guarda a última versão coletada de cada série.

## Exemplos

Média anual da taxa de juros diária da Anbima em uma série, ignorando nulos (a unidade está em `series`; `ano` é a partição, o ano de `data`):

```python
import duckdb

duckdb.sql("""
    SELECT ano, avg(valor) AS media
    FROM read_parquet('lake/ipeadata/valores/**/*.parquet', hive_partitioning = true)
    WHERE codigo_serie = 'ANBIMA366_TJTLN12366' AND valor IS NOT NULL
    GROUP BY ano ORDER BY ano
""").show()
```

## Referências

- API do Ipeadata (entidades Metadados e Valores): http://www.ipeadata.gov.br/api/
- Direitos de uso: http://www.ipeadata.gov.br/iframe_direitouso.aspx
