# Data-Literacy-WS-26---Group-2
Project for the Lecture Data Literacy at the University of Tübingen. The topic is on the analysis of flight data from commerical flights.

# Flight route efficiency: analyzing route deviations, costs and emissions

**Course:** Data Literacy (Winter Semester 2026/27)  
**Group:** Group 02  
- Adam König (4011639)
- Evy Billich (4106803)
- Sarah Naja (6329420)
- Marie Schygulla (6385037)

## 1. Project overview & research question

Airlines file detailed flight plans prior to departure, yet actual flight trajectories frequently diverge from planned routes due to different reasons, e.g. air traffic control routing, weather, airspace restrictions or operational reasons. 

Initially, our project aimed to isolate the impact of major geopolitical and technical crises on flight paths. The assumption being that some sufficently severe crisis would affect flight paths in an easily detectible way.
However, an exploratory analysis of real-world aviation archives (we've chosen EUROCONTROL's ADRR as our primary source) revealed that isolating crisis-specific anomalies across global traffic probably requires processing terabytes of raw data to gain a statistically significant insight. General route deviations happen continuously across everyday commercial aviation, so it's difficult to isolate those caused by a crisis. 

Accordingly, we refined/modified our core research questions to:
1. **Frequency & magnitude:** How often and how significantly do actual flight paths deviate from planned routes (both longer reroutes and shorter direct routings)?
2. **Economic & environmental impact:** What are the resulting financial costs (fuel burn) and $\text{CO}_2$ emissions associated with these route length differences?
3. **Impact of crisis on flight paths (OPTIONAL):** How do major geopolitical crises (and natural disasters) impact flight paths?
4. **Predictive outlook (stretch goal):** Can we model expected route deviations and cost thresholds? 

Our assumption going into the analysis is that overall flight paths are created very conservatively, because calculations around fuel have to be precise. Consequentaly flight routes will usually be slightly more efficent than predicted, this effect should be especially noticeable on long distance flights. However, we expect significant outliers to this rule where significant crisis occur, probably mostly weather related.

## 2. Datasets & data governance

### Primary dataset: EUROCONTROL R&D Data Archive (ADRR)
- **Content:** Comprehensive European flight data containing both filed flight plans and actual flown trajectories, flight distances, aircraft types and baseline emissions metrics.
- **Structure:** Distributed in ~2 GB compressed blocks, each split across eight relational files covering flight headers, trajectory points and airspace segments.
- **Data access & licensing note:** Due to EUROCONTROL's strict licensing terms, **raw datasets cannot be redistributed publicly**. To comply with data governance rules while keeping this repository public for grading, raw data files are excluded via `.gitignore`. All data-loading scripts are documented here and the dataset subset will be provided separately to the course instructors upon request.

### Optional/supplementary sources
- **OpenSky Network API:** Live and historical ADS-B state vectors (JSON format). May be used selectively to supplement non-European flight segments if needed.
- **OpenAP (Open Aircraft Performance Model):** Used to estimate aircraft-specific fuel consumption and emissions based on trajectory distance and aircraft model. Possibly other API, if we find a better one. 

## 3. Scope & methodology

1. **Controlled comparisons:** Filter and group flights by specific origin-destination pairs and identical aircraft models to prevent a fleet mix bias.
2. **Distance & efficiency metrics:** 
   - Compare **planned route distance** vs. **actual flown distance** vs. **theoretical great-circle distance** (accounting for curvature of the earth).
   - Quantify both positive deviations (inefficient detours) and negative deviations (e.g. long-haul flights flying shorter trajectories than in the initial flight plans).
3. **Cost & emissions estimation:** Map distance to fuel burn and $\text{CO}_2$ output using aircraft performance parameters (e.g. possibly OpenAP) and standard aviation fuel cost benchmarks.
4. *OPTIONAL* **Initial research question:** While evaluating the data regarding to magnitude and frequency, we will also check how much a flight plan deviates from a mathematical ideal. Should a statistically significant enough number deviate above a certain threshold (which is to be determined): Map deviation from ideal to cause.
5. *OPTIONAL* **Exploratory & predictive modeling** 

## 4. Current status & roadmap

- [x] **Data acquisition:** Accredited EUROCONTROL R&D account established and initial data blocks downloaded.
- [x] **Initial exploratory pipeline:** Python script implemented to parse multi-file EUROCONTROL blocks, group flights by route and compute planned-vs.-actual distance differentials.
- [ ] **Fuel & emissions integration:** Connect route distance to aircraft-specific fuel/emissions (models?).
- [ ] **Visualization & modeling:** Generate statistical summaries, route visualizations and possibly predictive cost models.
