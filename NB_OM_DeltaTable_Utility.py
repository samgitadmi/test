# Databricks notebook source
#Commented By Siva
#def azuresqldbdataframe(
                        #jdbcHostname,
                        #jdbcPort,
                        #jdbcUsername,
                        #jdbcPassword,
                        #jdbcDatabase,
                        ##ScopeName,
                        #TableName,
                    #):

    #jdbcDriver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    #jdbcUrl = f"jdbc:sqlserver://{jdbcHostname}:{jdbcPort};databaseName={jdbcDatabase};user={jdbcUsername};password=#{jdbcPassword}"

    #data = (
        #spark.read.format("jdbc")
        #.option("url", jdbcUrl)
        #.option("dbtable", TableName)
        #.option("user", jdbcUsername)
        #.option("password", jdbcPassword)
        #.load()
    #)

    #return data

# COMMAND ----------

#Write data to destination based on the parameters
#targetdf --> this is the existing data, that will be the target data
#updatedf --> this is the new dataset to be merged
#loadtype --> can be full or incremental
#mergekeys --> in case of incremental, will do the update using these keys
def writeData(targetdf, updatedf, isfullload, mergekeys):

    if isfullload == 'N': #add a check on mergekeys for incremental. It should not be null and not NA and column present in merge keys should present in source and target
        
        src_alias = 's'
        tgt_alias = 't'
        
        merge_condition = creatMergeCond(mergekeys,tgt_alias,src_alias) 

        print(f'merging data on keys --> {merge_condition}')
        #output for merge_condition is s.OrderKey=t.OrderKey and s.OrderLineKey = t.OrderLineKey from below function creatMergeCond
        (
             targetdf.alias(tgt_alias)
            .merge(updatedf.alias(src_alias), merge_condition) 
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    elif isfullload == 'Y':
        print(f'writing full data ')
        writeDelta(updatedf,destinationfile_path)

# COMMAND ----------

#creat a merge condition string
#mergekeys -- it will be paseed from ADF, with ## separated
#alias_tgt, alias_src -->these are alias names
def creatMergeCond(mergekeys, alias_tgt, alias_src):
    mkeys = getMergeKeysList(mergekeys)
    list_keys = []
    for i in mkeys:
        list_keys.append(f' {alias_src}.{i} == {alias_tgt}.{i} ') 
    
    condition = ('and').join(list_keys) ##Output will be s.OrderKey==t.OrderKey and s.OrderLineKey == t.OrderLineKey
    
    return condition

# COMMAND ----------

def getMergeKeysList(mergekeys):
    mkeys = []    
    if(len(mergekeys) > 0):
        mkeys = mergekeys.split('##')
    
    return mkeys

# COMMAND ----------

#get the required scehma from the schemaConfiguration files
#schemaname --> is comeing from ADF
#Add all the schemas here in if else 
def getSchema(schemaname):
    #schema = StructType([])
    if schemaname == 'orderviewSchema':
        schema = orderviewSchema
    elif schemaname == 'OrganisationsSchema':
        schema = OrganisationsSchema  
    elif schemaname == 'orderpaymettypeSchema':
        schema = orderpaymettypeSchema  
    elif schemaname == 'contactsSchema':
        schema = contactsSchema 
    elif schemaname == 'organisationaddressesSchema':
        schema = organisationaddressesSchema
    elif schemaname == 'ordercancelreasontypeSchema':
        schema = ordercancelreasontypeSchema
    elif schemaname == 'envorderlinescountrytypeSchema':
        schema = envorderlinescountrytypeSchema 
    elif schemaname == 'envorderlinescountytypeSchema':
        schema = envorderlinescountytypeSchema
    elif schemaname == 'orderinpmettypeSchema':
        schema = orderinpmettypeSchema
    elif schemaname == 'envorderlinesinsuredtypeSchema':
        schema = envorderlinesinsuredtypeSchema 
    elif schemaname == 'envorderlineslayerSchema':
        schema = envorderlineslayerSchema
    elif schemaname == 'ordertypeSchema':
        schema = ordertypeSchema
    elif schemaname == 'orderLinesoutmetSchema':
        schema = orderLinesoutmetSchema
    elif schemaname == 'envsitepurposetypeSchema':
        schema = envsitepurposetypeSchema
    elif schemaname == 'envsiteredevelopmenttypeSchema':
        schema = envsiteredevelopmenttypeSchema 
    elif schemaname == 'envsitetenuretypeSchema':
        schema = envsitetenuretypeSchema
    elif schemaname == 'envorderlinesprofessionaltypeSchema':
        schema = envorderlinesprofessionaltypeSchema
    elif schemaname == 'envsitetypeSchema':
        schema = envsitetypeSchema 
    elif schemaname == 'envorderstatustypeSchema':
        schema = envorderstatustypeSchema
    elif schemaname == 'envorderlinesstatusSchema':
        schema = envorderlinesstatusSchema
    elif schemaname == 'contactstatustypeSchema':
        schema = contactstatustypeSchema
    elif schemaname == 'mailingtypeSchema':
        schema = mailingtypeSchema
    elif schemaname == 'orderquestionsSchema':
        schema = orderquestionsSchema
    elif schemaname == 'NA' or schemaname == None or schemaname == '':
        schema=''    
    return schema

# COMMAND ----------

# commented By Siva
#this will read files based on format, path and schema
#def readFile(fileformat, filePath, schemaName = ''):
    #try:
        #schema = getSchema(schemaName)
        #if fileformat.lower() == 'csv':        
            #if schema == '':
                ##df = spark.read.format('csv').option('header', True).option('inferSchema', True).load(filePath)
                #df = spark.read.format('csv').option('header', True).option('multiLine', True).load(filePath)
            #else:
                #df = spark.read.format('csv').option('header', True).option('multiLine', True).schema(schema).load(filePath)
        #elif fileformat.lower() == 'parquet':        
            #df = spark.read.format('parquet').schema(schema).load(filePath)
        #elif fileformat.lower() == 'delta':  
            #df = spark.read.format('delta').load(filePath) 
        #else:
             #df = spark.createDataFrame([], StructType([StructField('BlankSchema', StringType(), True)]))
    #except:
        #df = spark.createDataFrame([], StructType([StructField('BlankSchema', StringType(), True)]))
    #return df

# COMMAND ----------

#write data to delta based on dataframe and destination
def writeDelta_append(df, destinationPath):
    df.write\
      .format('delta')\
      .mode('append')\
      .save(destinationPath)

# COMMAND ----------


#write data to delta based on dataframe and destination
def writeDelta(df, destinationPath):
    df.write\
      .option('mergeSchema', True)\
      .option('overwriteSchema', True)\
      .format('delta')\
      .mode('overwrite')\
      .save(destinationPath)

# COMMAND ----------

#check directory exist or not
def directoryExist(dir):
    try:
        dbutils.fs.ls(dir)
    except:
        return False
    return True
