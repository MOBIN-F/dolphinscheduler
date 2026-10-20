<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
The config is valid. Now tune it for the performance and the reliability of the job: the tuning rules of the platform give these changes ([required] ones prevent failures or lost data, the others make the job faster):

{{TUNING}}

Apply ALL of them to the config, keep everything else unchanged, and keep the values the user explicitly asked for (e.g. a start position or a parallelism they gave): then leave that option as it is and say why. A nested option such as `kafka.config.auto.offset.reset` goes into the existing `kafka.config` block. Output the complete tuned config in ONE ```hocon code block, then a short section titled "调优说明" (or "Tuning" when the user writes in English) with one line per change: the option, the value and the reason, in the language the user writes in.
