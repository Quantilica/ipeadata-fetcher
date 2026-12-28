# ipeadata-fetcher

[![CI](https://github.com/Quantilica/ipeadata-fetcher/actions/workflows/test.yml/badge.svg)](https://github.com/Quantilica/ipeadata-fetcher/actions/workflows/test.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)

Coletor e conversor Lake Hive para dados abertos de **Instituto de Pesquisa Econômica Aplicada (Ipeadata)** (`ipeadata`), parte do ecossistema [Quantilica](https://quantilica.com).

## Instalação

### Via CLI Quantilica (recomendado)

```bash
quantilica install ipeadata
```

Para instalar com suporte à conversão Parquet Lake:

```bash
quantilica install ipeadata --extra analysis
```

### Como biblioteca Python

```bash
uv add ipeadata-fetcher --index https://index.quantilica.com/simple/
```

Com o extra de análise analítica:

```bash
uv add 'ipeadata-fetcher[analysis]' --index https://index.quantilica.com/simple/
```

## Uso via CLI

```bash
# Listar conjuntos disponíveis
quantilica ipeadata list

# Verificar novos arquivos e frescor
quantilica ipeadata check

# Sincronizar arquivos para o diretório local bruto
quantilica ipeadata sync -o /data/ipeadata

# Converter acervo bruto para o Universal Hive Parquet Lake
quantilica ipeadata convert -i /data/ipeadata --lake /data/lake
```

### Série regerada em outra ordem

O OData do Ipeadata devolve as observações de uma série sem ordem estável, então o mesmo dado baixado duas vezes pode chegar com as linhas em ordem diferente (e sha256 diferente). O bruto é versionado pelo sha256, por isso o `sync` compara o **conteúdo canônico** (`ipeadata_fetcher.regeneracao.hash_canonico`: observações ordenadas, números comparados pelos dígitos e pelo expoente, envelope incluído) com o da versão vigente (a de maior carimbo) antes de aceitar a cópia nova. O arquivo guardado nunca é reordenado: a normalização só serve para comparar. Cada série é baixada primeiro numa pasta de trabalho `.reverificacao-*` dentro de `-o`, removida ao fim (uma interrupção forçada pode deixá-la: o próximo `sync` remove as com mais de um dia, e o conversor do lake ignora pastas ocultas).

O que acontece com a cópia nova:

- **Mesmo dado, outra ordem:** a cópia nova é descartada, a versão guardada continua como está e o sidecar dela registra a conferência (`verified_at`); o resumo do `sync` mostra a série como `regerado-sem-mudanca`.
- **Dado diferente:** se o destino não existe, ou é a vigente e tem um sidecar legível que descreve o dado (ou só o sidecar), a versão nova ocupa o nome, como no download comum; guardar a versão anterior cabe a quem registra as versões fora deste pacote.
- **Dado no destino sem sidecar válido** (sem sidecar, sidecar ilegível, sidecar que declara outro `sha256`, ou dado que não se consegue ler): **nunca é substituído**, porque sem descrição confiável ele pode ser a única cópia daquele conteúdo. Cópia nova com os mesmos bytes só entrega o sidecar dela (se o do arquivo está ausente ou ilegível; um sidecar legível de outro `sha256` não é regravado); com as mesmas observações é descartada, com um aviso no log e a série vai para as puladas; com conteúdo diferente a série falha no resumo do `sync` (o arquivo, o `sha256` do dado e o declarado, e o que fazer), as demais seguem, e as séries com conflito ganham uma linha própria no resumo. Dê ao arquivo local um sidecar válido, ou preserve-o, antes de coletar a série de novo; enquanto isso ela falha a cada coleta.
- **Carimbo que recua** (a fonte volta a servir um `SERATUALIZACAO` menor que o da vigente): a cópia nova é comparada com a vigente e com o destino. Igual ao destino: descartada. Diferente: só o dado exato que o sidecar do destino, sem dado, descreve é gravado de volta; senão a série falha, sem sobrescrever nada.
- **Carimbo novo com o mesmo dado:** fica a versão anterior; como o nome com o carimbo novo nunca passa a existir, o `check` continua indicando download dessa série até o catálogo mudar de novo.

Onde o dado local é apagado depois do envio e só o sidecar fica, a comparação usa o `content_sha256` do sidecar, ligado ao `sha256` dele (`metadata.content_sha256_de`); sidecars gravados antes desta regra não têm o hash, então a primeira cópia nova de cada série entra como versão nova (já com o hash) e as seguintes são comparadas.

## Documentação dos dados

O que cada dataset contém, de onde vem, como chega ao lake e os cuidados de uso: [docs/README.md](docs/README.md).

### Parquet tipado e contrato de colunas

O Parquet do lake é **tipado** e tem nomes descritivos em português (`SERCODIGO` → `codigo_serie`, `VALDATA` → `data`, `VALVALOR` → `valor`, `NIVNOME` → `nome_nivel_territorial`, `TERCODIGO` → `codigo_territorio`). `data` é `date` (a fonte entrega a meia-noite com o fuso de Brasília; o contrato lê o texto direto com o formato `ymd_zero` e o lake guarda a data local escrita), `valor` é `float64` (as séries trazem de nenhuma a muitas casas decimais), `SERATUALIZACAO` vira instante em UTC, os indicadores viram lógicos e os códigos (série, tema, território, país) continuam texto. Nos valores, `base` ou `nivel`, `periodicidade` e `ano` não ficam dentro do Parquet: o leitor os obtém do nome do diretório.

Cada dataset tem um **contrato de colunas**, um arquivo `contratos/<dataset_id>.columns.toml` empacotado com o fetcher. Ele é a fonte única de nomes e tipos: diz o nome da coluna no lake, a chave na fonte, o tipo, o formato, a descrição e a unidade que alimentam a documentação. O conversor o lê por `ipeadata_fetcher.lake.contrato(dataset_id)` e o aplica na escrita; o rodapé do Parquet registra `quantilica.schema_version` e o contrato (nos arquivos agrupados por ano, em cada série membro).

- Uma chave do JSON que o contrato não declara **faz a conversão falhar**, com o nome da coluna na mensagem: declare-a no contrato (e suba `contract_version`) antes de reconverter.
- Um valor que não converte derruba a série (ou a dimensão) quando passa de 0,1% das linhas; abaixo disso vira nulo e é contado no rodapé (`quantilica.cast_nulls`).
- Mudar o contrato (versão ou conteúdo) faz o próximo `convert` reconverter os arquivos, sem `--force`.

## Licença

Distribuído sob licença MIT. Consulte [LICENSE](LICENSE) para mais detalhes.
