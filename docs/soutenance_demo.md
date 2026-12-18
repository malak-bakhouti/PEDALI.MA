# Fiche de demonstration (soutenance, 10 minutes)

Repetee le 11/12/2026 : streaming 78 s, graphes 159 s. Le script n'ecrit pas dans les donnees des rapports.

## La veille / avant de passer

Depuis le dossier du depot, Docker Desktop demarre :

```powershell
cd docker; docker compose -f docker-compose.yml -f docker-compose.storage.yml up -d; cd ..
```

- Verifier `docker ps` : `pedali-kafka`, `pedali-spark-master`, deux workers, `pedali-minio`, `pedali-jupyter`.
- Faire un essai complet des deux commandes ci-dessous.
- Garder ouverts : le terminal (police agrandie), les diapos, les deux cartes `screenshots/jalon2_reseau_*.png`.
- Interfaces sur la machine de repetition (ports changes dans `docker/.env`) : Spark Master http://localhost:18080 (le 8080 est pris par une autre application), MinIO http://localhost:9011, Jupyter http://localhost:8888.

## Pendant la soutenance

| Moment | Diapo | Action |
|---|---|---|
| 3:30 | 5 (streaming) | Lancer la demo streaming, montrer les micro-batchs |
| 5:00 | 6 (pipeline) | Lancer la demo graphes, continuer a parler |
| 7:40 environ | 8 (graphes) | Montrer le resultat dans le terminal et les cartes |

Ne pas lancer les deux en meme temps : le cluster n'a que 4 CPU.

```powershell
pwsh -File scripts\demo_soutenance.ps1 streaming
```

A montrer : les lignes `### ... micro-batch`, le tableau ville / statut (mode complete), les fenetres de 10 minutes.

```powershell
pwsh -File scripts\demo_soutenance.ps1 graphes
```

A montrer : `400 sommets, 11484 aretes`, aucune arete orpheline, 4 composantes (les 4 villes), `S-CAS-005` en urgence. Les cartes sont copiees dans `%TEMP%\pedali_demo`.

Les durees PageRank affichees varient d'un lancement a l'autre : ne pas les annoncer de memoire.

## Si la demo echoue

Ne pas depanner devant le jury : ouvrir les preuves de `reports/` (`streaming_part4_console.txt`, `graphframes_output.txt`, `graphx_output.txt`) et les cartes de `screenshots/`.

## Question probable

« Dans quel sens se fait le reequilibrage ? » On apporte des velos **de `S-CAS-084` vers `S-CAS-005`** (la station qui se vide).
